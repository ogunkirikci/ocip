use ocip_core::inspection::{
    Inspection, InspectionError, LiteralDetector, Policy, inspect_buffered,
};
use ocip_core::resources::{ByteLimits, WorkerStop};
use ocip_core::session::Decision;
use ocip_core::streaming::{CreditError, LiteralStream, OutputCredit, StreamingError};

const LIMITS: ByteLimits = ByteLimits {
    metadata_bytes: 512,
    chunk_bytes: 1_024,
    input_bytes: 8_192,
    output_bytes: 8_192,
};

fn ready() -> Result<(), WorkerStop> {
    Ok(())
}

#[test]
fn emits_committed_prefix_while_a_utf8_match_is_still_incomplete() {
    let mut stream = LiteralStream::new("é🦀", "X", LIMITS).unwrap();
    assert_eq!(stream.lookahead_bytes(), 5);
    assert_eq!(stream.push(b"start \xc3", ready).unwrap(), "start ");
    assert_eq!(stream.push(b"\xa9\xf0\x9f", ready).unwrap(), "");
    assert_eq!(stream.push(b"\xa6\x80 tail", ready).unwrap(), "X tail");
    let completion = stream.finish(ready).unwrap();
    assert!(completion.output.is_empty());
    assert_eq!(completion.output_bytes, 12);
    assert_eq!(completion.decision, Decision::Modify { output_bytes: 12 });
}

#[test]
fn agrees_with_buffered_replacement_at_every_byte_partition() {
    for (body, pattern, replacement) in [
        ("ééééé", "éé", "🦀"),
        ("x🦀aéz", "🦀a", "z"),
        ("aaaaa", "aa", ""),
        ("aé", "é🦀", "X"),
        ("same", "same", "same"),
        ("", "x", "X"),
    ] {
        let buffered = inspect_buffered(
            body.as_bytes(),
            Policy::Mask { replacement },
            &LiteralDetector::new(pattern).unwrap(),
            LIMITS,
            ready,
        )
        .unwrap();
        let expected = match &buffered {
            Inspection::Modify(output) => output,
            Inspection::Allow => body,
            Inspection::Block => unreachable!(),
        };

        let bytes = body.as_bytes();
        for mask in 0..1 << bytes.len().saturating_sub(1) {
            let mut stream = LiteralStream::new(pattern, replacement, LIMITS).unwrap();
            let mut output = String::new();
            let mut start = 0;
            for end in 1..bytes.len() {
                if mask & (1 << (end - 1)) != 0 {
                    output.push_str(&stream.push(&bytes[start..end], ready).unwrap());
                    start = end;
                }
            }
            output.push_str(&stream.push(&bytes[start..], ready).unwrap());
            let completion = stream.finish(ready).unwrap();
            output.push_str(&completion.output);
            assert_eq!(output, expected, "{body:?} with partitions {mask:b}");
            assert_eq!(completion.decision, buffered.decision());
            assert_eq!(completion.output_bytes, output.len() as u64);
        }
    }
}

#[test]
fn invalid_or_truncated_utf8_closes_the_stream_without_more_output() {
    let mut stream = LiteralStream::new("é", "X", LIMITS).unwrap();
    assert_eq!(stream.push(b"ok", ready).unwrap(), "ok");
    assert_eq!(stream.push(b"\xc3", ready).unwrap(), "");
    assert_eq!(
        stream.finish(ready),
        Err(StreamingError::Inspection(InspectionError::InvalidContent))
    );
    assert_eq!(stream.output_bytes(), 2);
    assert_eq!(stream.push(b"\xa9", ready), Err(StreamingError::Closed));

    let mut stream = LiteralStream::new("é", "X", LIMITS).unwrap();
    assert_eq!(
        stream.push(b"valid prefix\xff", ready),
        Err(StreamingError::Inspection(InspectionError::InvalidContent))
    );
    assert_eq!(stream.output_bytes(), 0);
    assert_eq!(stream.finish(ready), Err(StreamingError::Closed));
}

#[test]
fn enforces_chunk_input_and_output_limits_before_returning_new_output() {
    let limits = ByteLimits {
        chunk_bytes: 2,
        input_bytes: 3,
        output_bytes: 5,
        ..LIMITS
    };
    let limit_error = Err(StreamingError::Inspection(InspectionError::SizeLimit));

    let mut stream = LiteralStream::new("a", "X", limits).unwrap();
    assert_eq!(stream.push(b"aaa", ready), limit_error);
    assert_eq!(stream.output_bytes(), 0);

    let mut stream = LiteralStream::new("a", "X", limits).unwrap();
    assert_eq!(stream.push(b"aa", ready).unwrap(), "XX");
    assert_eq!(stream.push(b"aa", ready), limit_error);
    assert_eq!(stream.output_bytes(), 2);

    let mut stream = LiteralStream::new("a", "é", limits).unwrap();
    assert_eq!(stream.push(b"aa", ready).unwrap(), "éé");
    assert_eq!(stream.push(b"a", ready), limit_error);
    assert_eq!(stream.output_bytes(), 4);
}

#[test]
fn cancellation_and_content_end_are_terminal() {
    assert!(matches!(
        LiteralStream::new("", "X", LIMITS),
        Err(StreamingError::EmptyPattern)
    ));
    let mut stream = LiteralStream::new("abc", "X", LIMITS).unwrap();
    assert_eq!(stream.push(b"ab", ready).unwrap(), "");
    assert_eq!(stream.finish(ready).unwrap().output, "ab");
    assert_eq!(stream.finish(ready), Err(StreamingError::Closed));

    let mut stream = LiteralStream::new("a", "X", LIMITS).unwrap();
    assert_eq!(
        stream.push(b"a", || Err(WorkerStop::Cancelled)),
        Err(StreamingError::Inspection(InspectionError::Worker(
            WorkerStop::Cancelled
        )))
    );
    assert_eq!(stream.finish(ready), Err(StreamingError::Closed));
}

#[test]
fn credit_waits_for_a_valid_cumulative_chunk_acknowledgement() {
    assert!(matches!(
        OutputCredit::new(3),
        Err(CreditError::WindowTooSmall)
    ));
    let mut credit = OutputCredit::new(4).unwrap();
    assert_eq!(credit.record_output(0), Err(CreditError::EmptyChunk));
    credit.record_output(1).unwrap();
    credit.record_output(3).unwrap();
    assert_eq!(credit.available_bytes(), 0);
    assert_eq!(credit.record_output(1), Err(CreditError::Exhausted));
    assert_eq!(
        credit.acknowledge(3),
        Err(CreditError::InvalidAcknowledgement)
    );
    assert_eq!(
        credit.acknowledge(5),
        Err(CreditError::InvalidAcknowledgement)
    );
    credit.acknowledge(1).unwrap();
    assert_eq!(credit.available_bytes(), 1);
    credit.record_output(1).unwrap();
    credit.acknowledge(1).unwrap();
    assert_eq!(credit.available_bytes(), 0);
    assert_eq!(
        credit.acknowledge(0),
        Err(CreditError::InvalidAcknowledgement)
    );
    credit.acknowledge(5).unwrap();
    assert_eq!(credit.available_bytes(), 4);
}

#[test]
fn credit_rejects_counter_overflow_without_consuming_the_window() {
    let mut credit = OutputCredit::new(u64::MAX).unwrap();
    credit.record_output(u64::MAX).unwrap();
    credit.acknowledge(u64::MAX).unwrap();
    assert_eq!(credit.record_output(1), Err(CreditError::CounterOverflow));
    assert_eq!(credit.available_bytes(), u64::MAX);
}

#[test]
fn block_on_match_discards_all_output_staged_in_the_current_push() {
    let mut stream = LiteralStream::block_on_match("é🦀", LIMITS).unwrap();
    assert_eq!(stream.push(b"safe", ready).unwrap(), "safe");
    assert_eq!(stream.push("é".as_bytes(), ready).unwrap(), "");
    assert_eq!(
        stream.push("🦀hidden".as_bytes(), ready),
        Err(StreamingError::Blocked),
    );
    assert_eq!(stream.output_bytes(), 4);
    assert_eq!(stream.finish(ready), Err(StreamingError::Closed));

    let mut stream = LiteralStream::block_on_match("é", LIMITS).unwrap();
    assert_eq!(
        stream.push("discardé".as_bytes(), ready),
        Err(StreamingError::Blocked)
    );
    assert_eq!(stream.output_bytes(), 0);
}
