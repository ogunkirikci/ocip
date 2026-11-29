use std::ops::Range;

use ocip_core::inspection::{
    Detector, Inspection, InspectionError, LiteralDetector, Policy, inspect_buffered,
};
use ocip_core::resources::{ByteLimits, WorkerStop};
use ocip_core::session::{BufferedSession, Decision, Event, EventOutcome, Side};

const LIMITS: ByteLimits = ByteLimits {
    metadata_bytes: 512,
    chunk_bytes: 1_024,
    input_bytes: 8_192,
    output_bytes: 8_192,
};

fn run(body: &[u8], policy: Policy<'_>, pattern: &str) -> Result<Inspection, InspectionError> {
    inspect_buffered(
        body,
        policy,
        &LiteralDetector::new(pattern).unwrap(),
        LIMITS,
        || Ok(()),
    )
}

fn expect_masked(result: Inspection, expected: &str) {
    assert_eq!(
        result.decision(),
        Decision::Modify {
            output_bytes: expected.len() as u64,
        }
    );
    let Inspection::Modify(body) = result else {
        panic!("expected modified body");
    };
    assert_eq!(body, expected);
}

#[test]
fn allows_or_blocks_by_policy() {
    assert!(matches!(
        run(b"marker", Policy::Allow, "marker"),
        Ok(Inspection::Allow)
    ));
    assert!(matches!(
        run(b"clean", Policy::Block, "marker"),
        Ok(Inspection::Block)
    ));
    assert!(matches!(
        run(b"has a marker", Policy::BlockOnMatch, "marker"),
        Ok(Inspection::Block)
    ));
    assert!(matches!(
        run(b"clean", Policy::BlockOnMatch, "marker"),
        Ok(Inspection::Allow)
    ));
}

#[test]
fn masks_every_utf8_input_split_identically() {
    let original = "aébéc".as_bytes();
    for split in 0..=original.len() {
        let mut session = BufferedSession::with_limits(Side::Server, LIMITS);
        assert_eq!(session.apply(Event::Start), Ok(EventOutcome::Applied));
        assert_eq!(session.apply(Event::Accepted), Ok(EventOutcome::Applied));

        let chunks = [&original[..split], &original[split..]];
        let mut body = Vec::new();
        for (sequence, chunk) in chunks
            .into_iter()
            .filter(|chunk| !chunk.is_empty())
            .enumerate()
        {
            assert_eq!(
                session.apply(Event::ContentChunk {
                    sequence: sequence as u64,
                    offset: body.len() as u64,
                    len: chunk.len() as u64,
                }),
                Ok(EventOutcome::Applied)
            );
            body.extend_from_slice(chunk);
        }
        assert_eq!(session.apply(Event::ContentEnd), Ok(EventOutcome::Applied));

        let result = run(&body, Policy::Mask { replacement: "X" }, "é").unwrap();
        expect_masked(result, "aXbXc");
    }
}

#[test]
fn chooses_leftmost_non_overlapping_matches() {
    let result = run(b"aaaaa", Policy::Mask { replacement: "X" }, "aa").unwrap();
    expect_masked(result, "XXa");
}

#[test]
fn leaves_unchanged_bodies_as_allow() {
    for body in [b"unmatched".as_slice(), b"same same", b""] {
        assert!(matches!(
            run(
                body,
                Policy::Mask {
                    replacement: "same"
                },
                "same"
            ),
            Ok(Inspection::Allow)
        ));
    }
}

#[test]
fn supports_an_empty_transformed_body() {
    let result = run(b"aaaa", Policy::Mask { replacement: "" }, "aa").unwrap();
    expect_masked(result, "");
}

#[test]
fn rejects_invalid_utf8_and_empty_patterns() {
    assert!(LiteralDetector::new("").is_none());
    for body in [&[0xff][..], &[0xc3][..]] {
        assert!(matches!(
            run(body, Policy::Allow, "x"),
            Err(InspectionError::InvalidContent)
        ));
    }
}

#[test]
fn checks_input_and_output_budgets_before_returning_output() {
    let limits = ByteLimits {
        input_bytes: 4,
        output_bytes: 5,
        ..LIMITS
    };
    let detector = LiteralDetector::new("a").unwrap();
    let policy = Policy::Mask { replacement: "é" };
    let run = |body: &[u8]| inspect_buffered(body, policy, &detector, limits, || Ok(()));

    expect_masked(run(b"aa!").unwrap(), "éé!");
    assert!(matches!(run(b"aa!!"), Err(InspectionError::SizeLimit)));
    assert!(matches!(run(b"aaaaa"), Err(InspectionError::SizeLimit)));
}

#[test]
fn checks_for_cancellation_and_timeout_during_detection() {
    for stop in [WorkerStop::Cancelled, WorkerStop::Timeout] {
        let mut checks = 0;
        let result = inspect_buffered(
            b"prefix marker",
            Policy::Mask { replacement: "X" },
            &LiteralDetector::new("marker").unwrap(),
            LIMITS,
            || {
                checks += 1;
                if checks == 5 { Err(stop) } else { Ok(()) }
            },
        );

        assert!(matches!(result, Err(InspectionError::Worker(actual)) if actual == stop));
        assert_eq!(checks, 5);
    }
}

#[test]
fn rejects_bad_detector_ranges_before_slicing() {
    struct BadMatch(Range<usize>);

    impl Detector for BadMatch {
        fn next_match(
            &self,
            _text: &str,
            _from: usize,
            _checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
        ) -> Result<Option<Range<usize>>, WorkerStop> {
            Ok(Some(self.0.clone()))
        }
    }

    for range in [0..0, 1..2, 0..5, 0..2] {
        let result = inspect_buffered(
            "éa".as_bytes(),
            Policy::Mask { replacement: "X" },
            &BadMatch(range),
            LIMITS,
            || Ok(()),
        );
        assert!(matches!(result, Err(InspectionError::InvalidMatch)));
    }
}

#[test]
fn json_masks_decoded_values_and_preserves_unmodified_source() {
    use ocip_core::inspection::{ContentProfile, inspect_profile};

    let source =
        br#" { "a\u00e9b" : [ "a\u00e9b", "keep\u0061", 9.00000000000000001e3000 ], "a\u00e9b":true } "#;
    let expected =
        br#" { "a\u00e9b" : [ "a\"\\b", "keep\u0061", 9.00000000000000001e3000 ], "a\u00e9b":true } "#;
    let profile =
        ContentProfile::from_media_type("Application/problem+json; charset=UTF-8").unwrap();
    assert_eq!(profile, ContentProfile::Json);
    let detector = LiteralDetector::new("é").unwrap();
    let verdict = inspect_profile(
        &profile,
        source,
        Policy::Mask {
            replacement: "\"\\",
        },
        &detector,
        ByteLimits {
            input_bytes: 1024,
            output_bytes: 1024,
            ..LIMITS
        },
        || Ok(()),
    )
    .unwrap();
    assert!(matches!(verdict, Inspection::Modify(ref result) if result == expected));
    assert!(profile.validates(expected));
    assert!(!profile.validates(br#""\uD800""#));
    assert!(!profile.validates(b"{} []"));
    assert!(profile.validates(br#"{"$serde_json::private::Number":false}"#));
    assert!(ContentProfile::from_media_type("application/json+zip").is_none());
}

#[test]
fn opaque_files_match_bytes_and_refuse_text_replacements() {
    use ocip_core::inspection::{ContentProfile, inspect_profile};

    let detector = LiteralDetector::new("é").unwrap();
    let inspect = |body, policy| {
        inspect_profile(
            &ContentProfile::File,
            body,
            policy,
            &detector,
            LIMITS,
            || Ok(()),
        )
    };
    assert!(matches!(
        inspect(b"\xff\x00", Policy::Allow),
        Ok(Inspection::Allow)
    ));
    assert!(matches!(
        inspect(b"\xff\xc3\xa9\x00", Policy::BlockOnMatch),
        Ok(Inspection::Block)
    ));
    assert!(matches!(
        inspect(b"\xff\x00", Policy::BlockOnMatch),
        Ok(Inspection::Allow)
    ));
    assert!(matches!(
        inspect(b"\xff", Policy::Mask { replacement: "X" }),
        Err(InspectionError::UnsupportedPolicy)
    ));
}
