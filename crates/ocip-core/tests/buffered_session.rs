use ocip_core::session::{
    BufferedSession, Decision, Event, EventOutcome, FinalStatus, SessionError, Side, State,
};

fn apply(session: &mut BufferedSession, event: Event) {
    assert_eq!(session.apply(event), Ok(EventOutcome::Applied));
}

fn active(side: Side) -> BufferedSession {
    let mut session = BufferedSession::new(side);
    apply(&mut session, Event::Start);
    apply(&mut session, Event::Accepted);
    session
}

fn input(sequence: u64, offset: u64, len: u64) -> Event {
    Event::ContentChunk {
        sequence,
        offset,
        len,
    }
}

#[test]
fn rejects_input_before_accepted_and_duplicate_start() {
    let mut unopened = BufferedSession::new(Side::Server);
    assert_eq!(
        unopened.apply(Event::Accepted),
        Err(SessionError::InvalidTransition)
    );
    assert_eq!(unopened.state(), State::Failed);

    for event in [input(0, 0, 1), Event::Start] {
        let mut session = BufferedSession::new(Side::Server);
        apply(&mut session, Event::Start);
        assert_eq!(session.apply(event), Err(SessionError::InvalidTransition));
        assert_eq!(session.state(), State::Failed);
    }
}

#[test]
fn checks_input_order_and_leaves_counters_unchanged_on_failure() {
    for (event, expected) in [
        (input(2, 2, 1), SessionError::InvalidSequence),
        (input(0, 2, 1), SessionError::InvalidSequence),
        (input(1, 1, 1), SessionError::InvalidOffset),
        (input(1, 3, 1), SessionError::InvalidOffset),
        (input(1, 2, 0), SessionError::EmptyChunk),
    ] {
        let mut session = active(Side::Server);
        apply(&mut session, input(0, 0, 2));
        assert_eq!(session.apply(event), Err(expected));
        assert_eq!(session.state(), State::Failed);
        assert_eq!(session.input_bytes(), 2);
    }
}

#[test]
fn rejects_input_byte_counter_overflow() {
    let mut session = active(Side::Server);
    apply(&mut session, input(0, 0, u64::MAX));
    assert_eq!(
        session.apply(input(1, u64::MAX, 1)),
        Err(SessionError::CounterOverflow)
    );
    assert_eq!(session.input_bytes(), u64::MAX);
    assert_eq!(session.state(), State::Failed);
}

#[test]
fn accepts_empty_input_and_waits_for_client_final_status() {
    for side in [Side::Server, Side::Client] {
        let mut session = active(side);
        apply(&mut session, Event::ContentEnd);
        apply(&mut session, Event::HalfClose);
        apply(&mut session, Event::Complete(Decision::Allow));
        assert_eq!(session.input_bytes(), 0);
        if side == Side::Client {
            assert_eq!(session.state(), State::AwaitingStatus(Decision::Allow));
            apply(&mut session, Event::FinalStatus(FinalStatus::Ok));
        }
        assert_eq!(session.state(), State::Completed(Decision::Allow));
    }
}

#[test]
fn rejects_duplicate_content_end_and_premature_half_close() {
    let mut duplicate = active(Side::Server);
    apply(&mut duplicate, Event::ContentEnd);
    assert_eq!(
        duplicate.apply(Event::ContentEnd),
        Err(SessionError::InvalidTransition)
    );
    assert_eq!(duplicate.state(), State::Failed);

    let mut premature = active(Side::Server);
    assert_eq!(
        premature.apply(Event::HalfClose),
        Err(SessionError::InvalidTransition)
    );
    assert_eq!(premature.state(), State::Failed);
}

#[test]
fn early_block_ignores_late_input_and_cancellation_on_server() {
    let mut session = active(Side::Server);
    apply(&mut session, Event::Complete(Decision::Block));
    for event in [
        input(0, 0, 1),
        Event::HalfClose,
        Event::Abort,
        Event::Cancel,
    ] {
        assert_eq!(session.apply(event), Ok(EventOutcome::Ignored));
    }
    assert_eq!(session.input_bytes(), 0);
    assert_eq!(session.state(), State::Completed(Decision::Block));
}

#[test]
fn rejects_early_allow_and_modify() {
    for decision in [Decision::Allow, Decision::Modify { output_bytes: 0 }] {
        let mut session = active(Side::Client);
        assert_eq!(
            session.apply(Event::Complete(decision)),
            Err(SessionError::InvalidTransition)
        );
        assert_eq!(session.state(), State::Failed);
    }
}

#[test]
fn accepts_sequenced_output_and_empty_modification() {
    for lengths in [&[][..], &[2, 1][..]] {
        let mut session = active(Side::Client);
        apply(&mut session, input(0, 0, 2));
        apply(&mut session, input(1, 2, 1));
        apply(&mut session, Event::ContentEnd);
        for (sequence, &len) in (0_u64..).zip(lengths) {
            apply(&mut session, Event::OutputChunk { sequence, len });
        }
        let decision = Decision::Modify {
            output_bytes: lengths.iter().sum(),
        };
        apply(&mut session, Event::Complete(decision));
        assert_eq!(session.state(), State::AwaitingStatus(decision));
        apply(&mut session, Event::FinalStatus(FinalStatus::Ok));
        assert_eq!(session.state(), State::Completed(decision));
    }
}

#[test]
fn rejects_output_before_input_end_and_invalid_terminal_size() {
    let mut session = active(Side::Client);
    let output = Event::OutputChunk {
        sequence: 0,
        len: 2,
    };
    assert_eq!(session.apply(output), Err(SessionError::InvalidTransition));

    for (decision, error) in [
        (
            Decision::Modify { output_bytes: 1 },
            SessionError::InvalidOutputLength,
        ),
        (Decision::Block, SessionError::InvalidTransition),
    ] {
        let mut session = active(Side::Client);
        apply(&mut session, Event::ContentEnd);
        apply(&mut session, output);
        assert_eq!(session.apply(Event::Complete(decision)), Err(error));
        assert_eq!(session.state(), State::Failed);
        assert_eq!(session.output_bytes(), 2);
    }
}

#[test]
fn rejects_skipped_output_sequence() {
    let mut session = active(Side::Client);
    apply(&mut session, Event::ContentEnd);
    assert_eq!(
        session.apply(Event::OutputChunk {
            sequence: 1,
            len: 1,
        }),
        Err(SessionError::InvalidSequence)
    );
    assert_eq!(session.state(), State::Failed);
    assert_eq!(session.output_bytes(), 0);
}

#[test]
fn rejects_duplicate_terminal_and_missing_terminal() {
    let mut duplicate = active(Side::Client);
    let block = Event::Complete(Decision::Block);
    apply(&mut duplicate, block);
    assert_eq!(duplicate.apply(block), Err(SessionError::InvalidTransition));
    assert_eq!(duplicate.state(), State::Failed);

    let mut missing = active(Side::Client);
    apply(&mut missing, Event::ContentEnd);
    assert_eq!(
        missing.apply(Event::FinalStatus(FinalStatus::Ok)),
        Err(SessionError::MissingTerminal)
    );
    assert_eq!(missing.state(), State::Failed);
}

#[test]
fn discards_terminal_decision_when_final_status_fails() {
    let mut session = active(Side::Client);
    apply(&mut session, Event::Complete(Decision::Block));
    apply(&mut session, Event::FinalStatus(FinalStatus::Failed));
    assert_eq!(session.state(), State::Failed);
}

#[test]
fn abort_and_transport_cancel_can_win_after_content_end() {
    let mut server = active(Side::Server);
    apply(&mut server, Event::ContentEnd);
    apply(&mut server, Event::Abort);
    assert_eq!(server.state(), State::Aborted);
    assert_eq!(
        server.apply(Event::Complete(Decision::Allow)),
        Ok(EventOutcome::Ignored)
    );

    let mut client = active(Side::Client);
    apply(&mut client, Event::ContentEnd);
    apply(&mut client, Event::HalfClose);
    apply(&mut client, Event::Complete(Decision::Allow));
    apply(&mut client, Event::Cancel);
    assert_eq!(
        client.apply(Event::FinalStatus(FinalStatus::Ok)),
        Ok(EventOutcome::Ignored)
    );
    assert_eq!(client.state(), State::Aborted);
}

#[test]
fn client_abort_request_waits_for_the_servers_result() {
    for (status, expected) in [
        (FinalStatus::Cancelled, State::Aborted),
        (FinalStatus::Ok, State::Completed(Decision::Block)),
    ] {
        let mut session = active(Side::Client);
        apply(&mut session, Event::Abort);
        apply(&mut session, Event::HalfClose);
        if status == FinalStatus::Ok {
            apply(&mut session, Event::Complete(Decision::Block));
        }
        apply(&mut session, Event::FinalStatus(status));
        assert_eq!(session.state(), expected);
    }
}
