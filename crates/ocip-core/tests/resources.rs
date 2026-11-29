use std::time::{Duration, Instant};

use ocip_core::resources::{
    Admission, AdmissionError, AdmissionLimits, ByteLimits, DeadlineError, OutputQueue,
    SessionClock, WorkerStop,
};
use ocip_core::session::{BufferedSession, Event, EventOutcome, SessionError, Side, State};

const BYTE_LIMITS: ByteLimits = ByteLimits {
    metadata_bytes: 512,
    chunk_bytes: 1_024,
    input_bytes: 8_192,
    output_bytes: 8_192,
};

fn admission() -> Admission {
    Admission::new(AdmissionLimits {
        global_sessions: 4,
        sessions_per_tenant: 2,
        workers: 2,
        worker_timeout: Duration::from_millis(100),
    })
}

fn active() -> BufferedSession {
    let mut session = BufferedSession::with_limits(Side::Server, BYTE_LIMITS);
    assert_eq!(session.apply(Event::Start), Ok(EventOutcome::Applied));
    assert_eq!(session.apply(Event::Accepted), Ok(EventOutcome::Applied));
    session
}

#[test]
fn metadata_and_transformation_have_inclusive_byte_limits() {
    assert!(BYTE_LIMITS.allows_metadata([16, 496]));
    assert!(!BYTE_LIMITS.allows_metadata([16, 497]));
    assert!(!BYTE_LIMITS.allows_metadata([u64::MAX, 1]));
    assert!(BYTE_LIMITS.allows_output(8_192));
    assert!(!BYTE_LIMITS.allows_output(8_193));
}

#[test]
fn rejects_input_before_accounting_bytes_over_the_limit() {
    let mut session = active();
    assert_eq!(
        session.apply(Event::ContentChunk {
            sequence: 0,
            offset: 0,
            len: 1_025,
        }),
        Err(SessionError::SizeLimit)
    );
    assert_eq!(session.input_bytes(), 0);

    let mut session = active();
    for sequence in 0..8 {
        assert_eq!(
            session.apply(Event::ContentChunk {
                sequence,
                offset: sequence * 1_024,
                len: 1_024,
            }),
            Ok(EventOutcome::Applied)
        );
    }
    assert_eq!(
        session.apply(Event::ContentChunk {
            sequence: 8,
            offset: 8_192,
            len: 1,
        }),
        Err(SessionError::SizeLimit)
    );
    assert_eq!(session.state(), State::Failed);
    assert_eq!(session.input_bytes(), 8_192);
}

#[test]
fn rejects_output_before_accounting_bytes_over_the_limit() {
    let mut session = active();
    assert_eq!(session.apply(Event::ContentEnd), Ok(EventOutcome::Applied));
    for sequence in 0..8 {
        assert_eq!(
            session.apply(Event::OutputChunk {
                sequence,
                len: 1_024
            }),
            Ok(EventOutcome::Applied)
        );
    }
    assert_eq!(
        session.apply(Event::OutputChunk {
            sequence: 8,
            len: 1
        }),
        Err(SessionError::SizeLimit)
    );
    assert_eq!(session.output_bytes(), 8_192);
    assert_eq!(session.state(), State::Failed);
}

#[test]
fn output_queue_limits_bytes_and_messages() {
    let mut queue = OutputQueue::new(2, 4);
    assert_eq!(queue.try_push(vec![1, 2, 3, 4]), Ok(()));
    assert_eq!(queue.try_push(vec![5]), Err(vec![5]));
    assert_eq!(queue.pop(), Some(vec![1, 2, 3, 4]));

    assert_eq!(queue.try_push(vec![5]), Ok(()));
    assert_eq!(queue.try_push(vec![6]), Ok(()));
    assert_eq!(queue.try_push(vec![7]), Err(vec![7]));
    assert_eq!(queue.pop(), Some(vec![5]));
    assert!(queue.can_push(3));
    assert_eq!(queue.try_push(vec![7, 8, 9]), Ok(()));
    assert_eq!(queue.pop(), Some(vec![6]));
    assert_eq!(queue.pop(), Some(vec![7, 8, 9]));
}

#[test]
fn tenant_and_global_slots_are_released_on_session_drop() {
    let admission = admission();
    let a1 = admission.try_open("a").unwrap();
    let _a2 = admission.try_open("a").unwrap();
    assert_eq!(
        admission.try_open("a").err(),
        Some(AdmissionError::TenantQuota)
    );
    let _b = admission.try_open("b").unwrap();
    let _c = admission.try_open("c").unwrap();
    assert_eq!(
        admission.try_open("c").err(),
        Some(AdmissionError::GlobalQuota)
    );

    drop(a1);
    let _a3 = admission.try_open("a").unwrap();
    assert_eq!(
        admission.try_open("d").err(),
        Some(AdmissionError::GlobalQuota)
    );
}

#[test]
fn shutdown_drains_sessions_and_retains_running_worker_slots() {
    let admission = admission();
    let session = admission.try_open("a").unwrap();
    let now = Instant::now();
    admission.close();
    assert_eq!(admission.try_open("b").err(), Some(AdmissionError::Closed));

    let worker = session.try_start_worker(now).unwrap();
    assert!(!admission.is_drained());
    drop(session);
    assert_eq!(worker.check(now), Err(WorkerStop::Cancelled));
    assert!(!admission.is_drained());
    drop(worker);
    assert!(admission.is_drained());
}

#[test]
fn timed_out_workers_keep_capacity_until_they_exit() {
    let admission = admission();
    let session = admission.try_open("a").unwrap();
    let now = Instant::now();
    let worker = session.try_start_worker(now).unwrap();
    let _second = session.try_start_worker(now).unwrap();
    assert_eq!(worker.check(now + Duration::from_millis(99)), Ok(()));
    assert_eq!(
        worker.check(now + Duration::from_millis(100)),
        Err(WorkerStop::Timeout)
    );
    assert_eq!(
        session.try_start_worker(now).err(),
        Some(AdmissionError::WorkersBusy)
    );

    drop(worker);
    let _replacement = session.try_start_worker(now).unwrap();
}

#[test]
fn idle_deadline_resets_on_progress_and_rejects_late_progress() {
    let start = Instant::now();
    let ms = Duration::from_millis;
    let mut clock = SessionClock::new(start, ms(2_000), ms(250), None).unwrap();
    assert_eq!(clock.progress(start + ms(249)), Ok(()));
    assert_eq!(
        clock.next_deadline(),
        (start + ms(499), DeadlineError::Idle)
    );
    assert_eq!(clock.progress(start + ms(499)), Err(DeadlineError::Idle));
}

#[test]
fn detector_processing_pauses_idle_but_preserves_total_deadline() {
    let start = Instant::now();
    let ms = Duration::from_millis;
    let mut clock = SessionClock::new(start, ms(2_000), ms(250), Some(start + ms(750))).unwrap();
    assert_eq!(clock.enter_processing(start + ms(200)), Ok(()));
    assert_eq!(clock.check(start + ms(450)), Ok(()));
    assert_eq!(clock.progress(start + ms(500)), Ok(()));
    assert_eq!(
        clock.next_deadline(),
        (start + ms(750), DeadlineError::Total)
    );
    assert_eq!(clock.check(start + ms(750)), Err(DeadlineError::Total));
}
