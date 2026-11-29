use ocip_core::{
    inspection::{
        ContentProfile, Inspection, InspectionError, LiteralDetector, Policy, inspect_profile,
    },
    resources::ByteLimits,
};

const MEDIA: &str = r#"multipart/form-data; boundary="Upload:B7""#;
const BOUNDARY: &str = "Upload:B7";
const LIMITS: ByteLimits = ByteLimits {
    metadata_bytes: 512,
    chunk_bytes: 1024,
    input_bytes: 16_384,
    output_bytes: 16_384,
};

fn profile() -> ContentProfile {
    ContentProfile::from_media_type(MEDIA).unwrap()
}

fn form(parts: &[(&str, &[u8])]) -> Vec<u8> {
    let mut form = Vec::new();
    for (headers, data) in parts {
        form.extend_from_slice(format!("--{BOUNDARY}\r\n{headers}\r\n\r\n").as_bytes());
        form.extend_from_slice(data);
        form.extend_from_slice(b"\r\n");
    }
    form.extend_from_slice(format!("--{BOUNDARY}--\r\n").as_bytes());
    form
}

fn inspect(body: &[u8], policy: Policy<'_>) -> Result<Inspection<Vec<u8>>, InspectionError> {
    inspect_profile(
        &profile(),
        body,
        policy,
        &LiteralDetector::new("é").unwrap(),
        LIMITS,
        || Ok(()),
    )
}

#[test]
fn masks_form_values_and_preserves_binary_files_and_metadata() {
    let field = r#"Content-Disposition: form-data; name="title;lang""#;
    let upload = concat!(
        "Content-Disposition: form-data; name=\"files\"; filename=\"a;b.bin\"\r\n",
        "Content-Type: application/octet-stream"
    );
    let second = r#"Content-Disposition: form-data; name="files"; filename="""#;
    let json = concat!(
        "Content-Disposition: form-data; name=\"meta\"\r\n",
        "Content-Type: application/json"
    );
    let charset = r#"Content-Disposition: form-data; name="_charset_""#;
    let binary = b"\x00\xff\xc3\xa9\r\n--Upload:B8\x00";

    let original = form(&[
        (field, "café".as_bytes()),
        (upload, binary),
        (second, b""),
        (json, br#"{"title":"caf\u00e9"}"#),
        (charset, b"UTF-8"),
    ]);
    let expected = form(&[
        (field, b"cafX"),
        (upload, binary),
        (second, b""),
        (json, br#"{"title":"cafX"}"#),
        (charset, b"UTF-8"),
    ]);
    assert!(profile().validates(&original));
    assert!(matches!(
        inspect(&original, Policy::Allow),
        Ok(Inspection::Allow)
    ));
    assert!(matches!(
        inspect(&original, Policy::Mask { replacement: "X" }),
        Ok(Inspection::Modify(output)) if output == expected
    ));
    assert!(profile().validates_replacement(&original, &expected));
    let mut tampered = expected;
    let location = tampered
        .windows(binary.len())
        .position(|bytes| bytes == binary)
        .unwrap();
    tampered[location] = b'x';
    assert!(!profile().validates_replacement(&original, &tampered));

    let raw_only = form(&[(upload, binary), (field, b"clean")]);
    assert!(matches!(
        inspect(&raw_only, Policy::BlockOnMatch),
        Ok(Inspection::Block)
    ));
    assert!(matches!(
        inspect(
            &form(&[(upload, b"\xff\xc3"), (second, b"\xa9")]),
            Policy::BlockOnMatch
        ),
        Ok(Inspection::Allow)
    ));
}

#[test]
fn rejects_ambiguous_or_incomplete_forms_and_replacement_delimiters() {
    for mime in [
        "multipart/form-data",
        "multipart/form-data; boundary=x; boundary=y",
        r#"multipart/form-data; boundary="trail ""#,
    ] {
        assert!(ContentProfile::from_media_type(mime).is_none(), "{mime}");
    }
    let field = r#"Content-Disposition: form-data; name="title""#;
    let charset = r#"Content-Disposition: form-data; name="_charset_""#;
    let with_extra = format!("{field}\r\nContent-Transfer-Encoding: base64");
    let nested = format!("{field}\r\nContent-Type: multipart/mixed; boundary=inner");
    let invalid = [
        form(&[(field, b"\xff")]),
        form(&[(charset, b"latin1")]),
        form(&[(&with_extra, b"YQ==")]),
        form(&[(&nested, b"")]),
        form(&[(field, b"x\n--Upload:B7--")]),
        form(&[(r#"Content-Disposition: form-data; name="x"; NAME="y""#, b"")]),
        form(&[(field, b"abc")])[..45].to_vec(),
    ];
    for body in invalid {
        assert!(!profile().validates(&body));
        assert!(matches!(
            inspect(&body, Policy::Block),
            Err(InspectionError::InvalidContent)
        ));
    }
    let form = form(&[(field, "é".as_bytes())]);
    assert!(matches!(
        inspect(
            &form,
            Policy::Mask {
                replacement: "\n--Upload:B7"
            }
        ),
        Err(InspectionError::InvalidContent)
    ));
}

#[test]
fn bounds_part_count_and_reassembled_output() {
    let field = r#"Content-Disposition: form-data; name="field""#;
    let parts = vec![(field, b"".as_slice()); 129];
    assert!(matches!(
        inspect(&form(&parts[..128]), Policy::Allow),
        Ok(Inspection::Allow)
    ));
    assert!(matches!(
        inspect(&form(&parts), Policy::Allow),
        Err(InspectionError::SizeLimit)
    ));

    let body = form(&[(field, "é".as_bytes())]);
    assert!(matches!(
        inspect_profile(
            &profile(),
            &body,
            Policy::Mask {
                replacement: "longer"
            },
            &LiteralDetector::new("é").unwrap(),
            ByteLimits {
                output_bytes: body.len() as u64,
                ..LIMITS
            },
            || Ok(()),
        ),
        Err(InspectionError::SizeLimit)
    ));
}

#[test]
fn streamed_forms_match_buffered_and_detect_a_file_match_across_chunks() {
    use ocip_core::{inspection::MultipartStream, session::Decision};
    let field = r#"Content-Disposition: form-data; name="title""#;
    let file = r#"Content-Disposition: form-data; name="file"; filename="test.bin""#;
    let input = form(&[(field, "aéb".as_bytes()), (file, b"\xffx\xc3\xa9\x00")]);
    let expected = form(&[(field, b"aXb"), (file, b"\xffx\xc3\xa9\x00")]);
    let ContentProfile::Multipart(boundary) = profile() else {
        unreachable!()
    };

    for width in 1..=80 {
        for (policy, expected_body, expected_decision) in [
            (Policy::Allow, input.as_slice(), Decision::Allow),
            (
                Policy::Mask { replacement: "X" },
                expected.as_slice(),
                Decision::Modify {
                    output_bytes: expected.len() as u64,
                },
            ),
        ] {
            let mut parser = MultipartStream::new(boundary.clone(), policy, "é", LIMITS);
            let mut output = Vec::new();
            for chunk in input.chunks(width) {
                output.extend(parser.push(chunk, &mut || Ok(())).unwrap());
            }
            let (tail, decision, bytes) = parser.finish(&mut || Ok(())).unwrap();
            output.extend(tail);
            assert_eq!(
                (output.as_slice(), decision, bytes),
                (expected_body, expected_decision, expected_body.len() as u64),
                "width {width}"
            );
        }
    }

    let mut parser = MultipartStream::new(boundary, Policy::BlockOnMatch, "é", LIMITS);
    let input = form(&[(field, b"clean"), (file, b"\xffx\xc3\xa9\x00")]);
    for chunk in input.chunks(1) {
        parser.push(chunk, &mut || Ok(())).unwrap();
    }
    assert_eq!(parser.finish(&mut || Ok(())).unwrap().1, Decision::Block);
}
