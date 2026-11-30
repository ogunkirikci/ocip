use std::{
    io::{BufRead, BufReader as StderrReader},
    net::SocketAddr,
    path::Path,
    process::{Child, Command, Stdio},
    time::Duration,
};

use ocip_client::{
    Client, ContentEncoding, Direction, MAX_BINARY_STREAM_BYTES, MAX_BUFFERED_BODY_BYTES, Outcome,
};
use ocip_server::InspectionService;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};
use tonic::transport::{Certificate, Identity};

const BODY: &[u8] = "aéb".as_bytes();
const BLOCK: &[u8] =
    b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nCache-Control: no-store\r\n\r\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn buffered_icap_and_native_ocip_agree_in_both_directions() {
    tokio::time::timeout(Duration::from_secs(25), parity())
        .await
        .expect("both services should complete the parity matrix");
}

async fn parity() {
    let certs = tempfile::tempdir().unwrap();
    let generator =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/local/generate-certs.sh");
    assert!(
        Command::new("bash")
            .arg(generator)
            .arg(certs.path())
            .status()
            .unwrap()
            .success()
    );
    let read = |file| std::fs::read(certs.path().join(file)).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("https://{}", listener.local_addr().unwrap());
    let identity = Identity::from_pem(read("server.pem"), read("server.key"));
    let root = Certificate::from_pem(read("ca.pem"));
    let service = InspectionService::local_demo().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(service.serve(listener, identity, root, async {
        let _ = stopped.await;
    }));
    let mut native = Client::connect(
        endpoint.clone(),
        "localhost".into(),
        read("ca.pem"),
        read("client-a.pem"),
        read("client-a.key"),
    )
    .await
    .unwrap();

    for (policy, verdict, delivered) in [
        ("test-allow", Decision::Allow, BODY),
        ("test-mask", Decision::Modify, b"aXb"),
        ("test-block", Decision::Block, b""),
        ("unknown-policy", Decision::Error, b""),
    ] {
        let bridge = Bridge::start(&endpoint, certs.path(), policy, policy);
        for direction in [Direction::Request, Direction::Response] {
            let (native_decision, native_bytes) =
                match native.inspect(BODY, policy, direction).await {
                    Ok(Outcome::Allow) => (Decision::Allow, BODY.to_vec()),
                    Ok(Outcome::Modify(body)) => (Decision::Modify, body),
                    Ok(Outcome::Block) => (Decision::Block, Vec::new()),
                    Err(_) => (Decision::Error, Vec::new()),
                };
            assert_eq!(
                (native_decision, native_bytes.as_slice()),
                (verdict, delivered)
            );

            let target = Target::for_direction(direction);
            let mut gateway = bridge.connect().await;
            let header = target.head(Some(BODY.len()), "text/plain");
            let mut request = target.icap_head(&header, true, "Allow: 204\r\n");
            request.extend_from_slice(b"4\r\na\xc3\xa9b\r\n0\r\n\r\n");
            gateway.get_mut().write_all(&request).await.unwrap();
            let response = Response::read(&mut gateway).await;
            assert_eq!(response.delivered(&target), (verdict, delivered));
            if verdict == Decision::Modify {
                assert!(response.http_head.starts_with(target.first_line()));
                assert!(response.http_head.ends_with(b"Content-Length: 3\r\n\r\n"));
                assert!(
                    !response
                        .http_head
                        .windows(7)
                        .any(|window| window == b"Digest:")
                );
                assert_eq!(
                    response
                        .http_head
                        .windows(5)
                        .any(|window| window == b"ETag:"),
                    direction == Direction::Request
                );
            }
        }
    }

    let bridge = Bridge::start(&endpoint, certs.path(), "test-allow", "test-block");
    check_wire(&bridge).await;
    check_buffered_profiles(&mut native, &bridge).await;
    check_streamed_replay(&bridge).await;
    let files = Bridge::start(&endpoint, certs.path(), "test-allow", "test-block-on-match");
    check_streamed_files(&files).await;
    let masking = Bridge::start(&endpoint, certs.path(), "test-mask", "test-mask");
    check_encoded_bodies(&files, &masking).await;
    let mut gateway = bridge.connect().await;
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    let target = Target::for_direction(Direction::Request);
    let head = target.head(None, "text/plain");
    gateway
        .get_mut()
        .write_all(&target.icap_head(&head, false, ""))
        .await
        .unwrap();
    let response = Response::read(&mut gateway).await;
    assert_eq!(
        response.delivered(&target),
        (Decision::Error, b"".as_slice())
    );
}

async fn check_wire(bridge: &Bridge) {
    let req = Target::for_direction(Direction::Request);
    let res = Target::for_direction(Direction::Response);
    let mut gateway = bridge.connect().await;
    for target in [&req, &res] {
        let request = format!(
            "OPTIONS icap://localhost/{} ICAP/1.0\r\nHost: localhost\r\n\r\n",
            target.path
        );
        gateway
            .get_mut()
            .write_all(request.as_bytes())
            .await
            .unwrap();
        let reply = Response::read(&mut gateway).await;
        assert_eq!(reply.status, 200);
        assert!(
            reply
                .fields
                .contains(&format!("Methods: {}\r\n", target.method))
        );
        assert!(reply.fields.contains("Preview: 1024\r\n"));
    }

    // Incomplete preview splits a UTF-8 code point. Only ICAP chunks are resumed.
    let head = req.head(None, "text/plain; charset=UTF-8");
    let mut preview = req.icap_head(&head, true, "Preview: 2\r\n");
    preview.extend_from_slice(b"2\r\na\xc3\r\n0\r\n\r\n");
    gateway.get_mut().write_all(&preview).await.unwrap();
    assert_eq!(Response::read(&mut gateway).await.status, 100);
    gateway
        .get_mut()
        .write_all(b"2\r\n\xa9b\r\n0\r\n\r\n")
        .await
        .unwrap();
    let reply = Response::read(&mut gateway).await;
    assert_eq!(
        (reply.status, reply.http_head, reply.body),
        (200, head, BODY.to_vec())
    );

    // A complete preview permits 204 even without Allow: 204.
    let head = req.head(Some(BODY.len()), "text/plain");
    let mut preview = req.icap_head(&head, true, "Preview: 4\r\n");
    preview.extend_from_slice(b"4\r\na\xc3\xa9b\r\n0; ieof\r\n\r\n");
    gateway.get_mut().write_all(&preview).await.unwrap();
    assert_eq!(Response::read(&mut gateway).await.status, 204);

    let head = req.head(Some(0), "text/plain");
    gateway
        .get_mut()
        .write_all(&req.icap_head(&head, false, ""))
        .await
        .unwrap();
    let reply = Response::read(&mut gateway).await;
    assert_eq!(
        (reply.status, reply.http_head, reply.body),
        (200, head, vec![])
    );

    let head = res.head(Some(BODY.len()), "text/plain");
    let mut wire = res.icap_head(&head, true, "Connection: close\r\n");
    wire.extend_from_slice(b"4\r\na\xc3\xa9b\r\n0\r\n\r\n");
    gateway.get_mut().write_all(&wire).await.unwrap();
    assert_eq!(Response::read(&mut gateway).await.http_head, BLOCK);
    assert_eq!(gateway.read(&mut [0]).await.unwrap(), 0);

    // Fail closed on malformed offsets, length disagreement, body limit,
    // unexpected continuation flags, non-text media and invalid UTF-8.
    for (header, framing, status) in [
        (
            req.head(Some(3), "text/plain"),
            b"4\r\ntest\r\n0\r\n\r\n".as_slice(),
            400,
        ),
        (req.head(None, "text/plain"), b"100001\r\n", 413),
        (req.head(None, "text/plain"), b"0; ieof\r\n\r\n", 400),
        (req.head(None, "application/xml"), b"", 415),
        (req.head(None, "text/plain"), b"1\r\n\xff\r\n0\r\n\r\n", 415),
    ] {
        let mut request = req.icap_head(&header, true, "");
        request.extend_from_slice(framing);
        check_rejected(bridge, &request, status).await;
    }
    check_rejected(
        bridge,
        b"REQMOD icap://localhost/reqmod ICAP/1.0\r\nHost: localhost\r\nEncapsulated: req-hdr=0, req-body=0\r\n\r\n",
        400,
    )
    .await;
}

async fn check_buffered_profiles(native: &mut Client, bridge: &Bridge) {
    let json = br#"{"message":"a\u00e9b"}"#;
    let modified = br#"{"message":"aXb"}"#;
    let outcome = native
        .inspect_content(
            json,
            "application/problem+json",
            "test-mask",
            Direction::Request,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, Outcome::Modify(output) if output == modified));
    assert!(matches!(
        native
            .inspect_content(b"{", "application/json", "test-allow", Direction::Request)
            .await,
        Err(ocip_client::ClientError::Inspection(
            ocip_client::ErrorReason::InvalidContent
        )),
    ));
    assert!(matches!(
        native
            .inspect_content(
                json,
                "application/json; charset=ISO-8859-1",
                "test-allow",
                Direction::Request
            )
            .await,
        Err(ocip_client::ClientError::Protocol),
    ));

    let prefix = "x".repeat(MAX_BUFFERED_BODY_BYTES - 4);
    let large_json = format!(r#""{prefix}é""#);
    assert_eq!(large_json.len(), MAX_BUFFERED_BODY_BYTES);
    assert!(matches!(
        native.inspect_content(large_json.as_bytes(), "application/json", "test-mask", Direction::Request).await,
        Ok(Outcome::Modify(output)) if output == format!(r#""{prefix}X""#).as_bytes(),
    ));

    let mut file = vec![0xff; MAX_BUFFERED_BODY_BYTES];
    assert!(matches!(
        native
            .inspect_content(
                &file,
                "application/octet-stream",
                "test-allow",
                Direction::Request
            )
            .await,
        Ok(Outcome::Allow),
    ));
    file.push(0);
    assert!(matches!(
        native
            .inspect_content(
                &file,
                "application/octet-stream",
                "test-allow",
                Direction::Request
            )
            .await,
        Err(ocip_client::ClientError::SizeLimit),
    ));
    file.pop();
    let req = Target::for_direction(Direction::Request);
    let head = req.head(Some(file.len()), "application/octet-stream");
    let mut wire = req.icap_head(&head, true, "");
    wire.extend_from_slice(format!("{:x}\r\n", file.len()).as_bytes());
    wire.extend_from_slice(&file);
    wire.extend_from_slice(b"\r\n0\r\n\r\n");
    let mut gateway = bridge.connect().await;
    gateway.get_mut().write_all(&wire).await.unwrap();
    let response = Response::read(&mut gateway).await;
    assert_eq!(
        (response.status, response.http_head, response.body),
        (200, head, file)
    );

    let content_type = "multipart/form-data; boundary=OCIP-Upload";
    let first = b"--OCIP-Upload\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x.bin\"\r\n\r\n";
    let end = b"\r\n--OCIP-Upload--\r\n";
    let raw_bytes = vec![0xff; MAX_BUFFERED_BODY_BYTES - first.len() - end.len()];
    let multipart = [first.as_slice(), raw_bytes.as_slice(), end.as_slice()].concat();
    assert_eq!(multipart.len(), MAX_BUFFERED_BODY_BYTES);
    assert!(matches!(
        native
            .inspect_content(&multipart, content_type, "test-allow", Direction::Request)
            .await,
        Ok(Outcome::Allow),
    ));
    let head = req.head(Some(first.len()), content_type);
    let mut truncated = req.icap_head(&head, true, "Allow: 204\r\n");
    truncated.extend_from_slice(format!("{:x}\r\n", first.len()).as_bytes());
    truncated.extend_from_slice(first);
    truncated.extend_from_slice(b"\r\n0\r\n\r\n");
    check_rejected(bridge, &truncated, 415).await;

    let head = req.head(Some(1), "application/json");
    let mut wire = req.icap_head(&head, true, "Allow: 204\r\n");
    wire.extend_from_slice(b"1\r\n{\r\n0\r\n\r\n");
    check_rejected(bridge, &wire, 415).await;
}

async fn check_streamed_replay(bridge: &Bridge) {
    let req = Target::for_direction(Direction::Request);
    let media = "multipart/form-data; boundary=Upload";
    let mut body =
        b"--Upload\r\nContent-Disposition: form-data; name=file; filename=test.bin\r\n\r\n"
            .to_vec();
    body.extend(std::iter::repeat_n(0xff, MAX_BUFFERED_BODY_BYTES));
    body.extend_from_slice(b"\r\n--Upload--\r\n");
    let head = req.head(None, media);
    let mut request = req.icap_head(&head, true, "");
    request.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
    request.extend_from_slice(&body);
    request.extend_from_slice(b"\r\n0\r\n\r\n");
    let mut gateway = bridge.connect().await;
    gateway.get_mut().write_all(&request).await.unwrap();
    let reply = Response::read(&mut gateway).await;
    assert_eq!(reply.status, 200);
    assert_eq!(reply.http_head, head);
    assert!(
        reply.body == body,
        "the replay must preserve every multipart byte"
    );

    let oversized = req.head(Some(MAX_BINARY_STREAM_BYTES + 1), media);
    check_rejected(bridge, &req.icap_head(&oversized, true, ""), 413).await;
}

async fn check_streamed_files(bridge: &Bridge) {
    let media = "application/octet-stream";
    let mut body = vec![0xff; MAX_BINARY_STREAM_BYTES];
    let req = Target::for_direction(Direction::Request);
    let res = Target::for_direction(Direction::Response);
    for (target, length) in [(&req, Some(body.len())), (&res, None)] {
        let head = target.head(length, media);
        let response = replay_file(bridge, target, &head, &body).await;
        assert_eq!(response.status, 200);
        assert_eq!(response.http_head, head);
        assert!(
            response.body == body,
            "binary replay must preserve every byte"
        );
        body.truncate(MAX_BUFFERED_BODY_BYTES + 1023);
    }

    body.extend_from_slice("é".as_bytes());
    let head = res.head(Some(body.len()), media);
    let response = replay_file(bridge, &res, &head, &body).await;
    assert_eq!(response.status, 200);
    assert_eq!(response.http_head, BLOCK);
    assert!(response.body.is_empty());

    let oversized = req.head(Some(MAX_BINARY_STREAM_BYTES + 1), media);
    check_rejected(bridge, &req.icap_head(&oversized, true, ""), 413).await;
    let mut request = req.icap_head(&req.head(None, media), true, "");
    request.extend_from_slice(format!("{:x}\r\n", MAX_BINARY_STREAM_BYTES + 1).as_bytes());
    check_rejected(bridge, &request, 413).await;
}

async fn replay_file(bridge: &Bridge, target: &Target, head: &[u8], body: &[u8]) -> Response {
    let mut gateway = bridge.connect().await;
    let mut head = target.icap_head(head, true, "");
    head.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
    let socket = gateway.get_mut();
    socket.write_all(&head).await.unwrap();
    socket.write_all(body).await.unwrap();
    socket.write_all(b"\r\n0\r\n\r\n").await.unwrap();
    Response::read(&mut gateway).await
}

async fn check_encoded_bodies(files: &Bridge, masking: &Bridge) {
    for (encoding, name) in [
        (ContentEncoding::Gzip, "gzip"),
        (ContentEncoding::Brotli, "br"),
    ] {
        let large = vec![0xff; MAX_BUFFERED_BODY_BYTES + 1];
        let mut encoded = Vec::new();
        encoding
            .encode(large.as_slice(), &mut encoded, MAX_BINARY_STREAM_BYTES)
            .await
            .unwrap();
        for direction in [Direction::Request, Direction::Response] {
            let target = Target::for_direction(direction);
            let head = encoded_head(&target, "application/octet-stream", name, encoded.len());
            let response = replay_file(files, &target, &head, &encoded).await;
            assert_eq!(
                (response.status, response.http_head, response.body),
                (200, head, encoded.clone())
            );

            let mut text = Vec::new();
            encoding.encode(BODY, &mut text, 256).await.unwrap();
            let head = encoded_head(&target, "text/plain", name, text.len());
            let response = replay_file(masking, &target, &head, &text).await;
            assert_eq!(response.status, 200);
            let header = std::str::from_utf8(&response.http_head).unwrap();
            assert!(header.contains(&format!("Content-Encoding: {name}\r\n")));
            assert!(header.contains(&format!("Content-Length: {}\r\n", response.body.len())));
            assert!(!header.contains("Digest:"));
            let mut decoded = Vec::new();
            encoding
                .decode(response.body.as_slice(), &mut decoded, 256)
                .await
                .unwrap();
            assert_eq!(decoded, b"aXb");
        }
        let request = Target::for_direction(Direction::Request);
        let head = encoded_head(&request, "text/plain", name, encoded.len());
        let response = replay_file(masking, &request, &head, &encoded).await;
        assert_eq!(response.status, 413);
        assert!(response.body.is_empty());
    }
}

fn encoded_head(target: &Target, media: &str, name: &str, length: usize) -> Vec<u8> {
    let mut head = target.head(Some(length), media);
    head.truncate(head.len() - 2);
    head.extend_from_slice(format!("Content-Encoding: {name}\r\n\r\n").as_bytes());
    head
}

async fn check_rejected(bridge: &Bridge, request: &[u8], status: u16) {
    let mut gateway = bridge.connect().await;
    gateway.get_mut().write_all(request).await.unwrap();
    let reply = Response::read(&mut gateway).await;
    assert_eq!(reply.status, status);
    assert!(reply.http_head.is_empty());
    assert!(reply.body.is_empty());
    assert_eq!(gateway.read(&mut [0]).await.unwrap(), 0);
}

struct Bridge(Child, SocketAddr);

impl Bridge {
    fn start(endpoint: &str, certs: &Path, request_policy: &str, response_policy: &str) -> Self {
        let child = Command::new(env!("CARGO_BIN_EXE_ocip-icap"))
            .args(["127.0.0.1:0", endpoint, "localhost"])
            .arg(certs)
            .args([request_policy, response_policy])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut bridge = Self(child, "127.0.0.1:0".parse().unwrap());
        let mut reader = StderrReader::new(bridge.0.stderr.take().unwrap());
        let mut announcement = String::new();
        reader.read_line(&mut announcement).unwrap();
        bridge.1 = announcement
            .trim()
            .strip_prefix("ICAP bridge listening on ")
            .unwrap_or_else(|| panic!("bridge startup failed: {announcement:?}"))
            .parse()
            .unwrap();
        // Drain connection diagnostics while the bridge runs.
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut reader, &mut std::io::sink());
        });
        bridge
    }

    async fn connect(&self) -> BufReader<TcpStream> {
        BufReader::new(TcpStream::connect(self.1).await.unwrap())
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Target {
    path: &'static str,
    method: &'static str,
    part: &'static str,
}

impl Target {
    fn for_direction(direction: Direction) -> Self {
        match direction {
            Direction::Request => Self {
                path: "reqmod",
                method: "REQMOD",
                part: "req",
            },
            Direction::Response => Self {
                path: "respmod",
                method: "RESPMOD",
                part: "res",
            },
            _ => unreachable!(),
        }
    }

    fn first_line(&self) -> &[u8] {
        match self.part {
            "req" => b"POST /echo HTTP/1.1\r\n",
            _ => b"HTTP/1.1 201 Created\r\n",
        }
    }

    fn head(&self, length: Option<usize>, content_type: &str) -> Vec<u8> {
        let mut header = self.first_line().to_vec();
        header.extend_from_slice(
            format!("Content-Type: {content_type}\r\nDigest: example\r\nETag: \"old\"\r\n")
                .as_bytes(),
        );
        if let Some(length) = length {
            header.extend_from_slice(format!("Content-Length: {length}\r\n").as_bytes());
        }
        header.extend_from_slice(b"\r\n");
        header
    }

    fn icap_head(&self, header: &[u8], has_body: bool, fields: &str) -> Vec<u8> {
        let context: &[u8] = if self.part == "res" {
            b"POST /echo HTTP/1.1\r\nHost: localhost\r\n\r\n"
        } else {
            b""
        };
        let request_section = if context.is_empty() {
            ""
        } else {
            "req-hdr=0, "
        };
        let body_section = if has_body { self.part } else { "null" };
        let mut request = format!(
            "{} icap://localhost/{} ICAP/1.0\r\nHost: localhost\r\n{fields}Encapsulated: {request_section}{}-hdr={}, {body_section}-body={}\r\n\r\n",
            self.method, self.path, self.part, context.len(), context.len() + header.len()
        )
        .into_bytes();
        request.extend_from_slice(context);
        request.extend_from_slice(header);
        request
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Decision {
    Allow,
    Modify,
    Block,
    Error,
}

struct Response {
    status: u16,
    fields: String,
    http_head: Vec<u8>,
    body: Vec<u8>,
}

impl Response {
    async fn read(io: &mut BufReader<TcpStream>) -> Self {
        let mut line = String::new();
        io.read_line(&mut line).await.unwrap();
        let status = line
            .split_whitespace()
            .nth(1)
            .unwrap_or_else(|| panic!("missing response: {line:?}"))
            .parse()
            .unwrap();
        let mut fields = String::new();
        loop {
            line.clear();
            assert_ne!(io.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            fields.push_str(&line);
        }

        let mut http_head = Vec::new();
        let mut body = Vec::new();
        if let Some(sections) = fields
            .lines()
            .find_map(|line| line.strip_prefix("Encapsulated: "))
        {
            let (section, offset) = sections
                .rsplit(", ")
                .next()
                .unwrap()
                .split_once('=')
                .unwrap();
            http_head.resize(offset.parse().unwrap(), 0);
            io.read_exact(&mut http_head).await.unwrap();
            if section != "null-body" {
                loop {
                    line.clear();
                    assert_ne!(io.read_line(&mut line).await.unwrap(), 0);
                    let length = usize::from_str_radix(line.trim_end(), 16).unwrap();
                    let start = body.len();
                    body.resize(start + length, 0);
                    io.read_exact(&mut body[start..]).await.unwrap();
                    let mut crlf = [0; 2];
                    io.read_exact(&mut crlf).await.unwrap();
                    assert_eq!(&crlf, b"\r\n");
                    if length == 0 {
                        break;
                    }
                }
            }
        }
        Self {
            status,
            fields,
            http_head,
            body,
        }
    }

    fn delivered(&self, target: &Target) -> (Decision, &[u8]) {
        match self.status {
            204 => {
                assert!(self.http_head.is_empty());
                assert!(self.body.is_empty());
                (Decision::Allow, BODY)
            }
            200 if self.http_head == BLOCK => {
                assert!(self.fields.contains("Encapsulated: res-hdr=0, null-body="));
                (Decision::Block, &self.body)
            }
            200 => {
                assert!(self.fields.contains(&format!(
                    "Encapsulated: {}-hdr=0, {}-body=",
                    target.part, target.part
                )));
                (Decision::Modify, &self.body)
            }
            502 => {
                assert!(self.http_head.is_empty());
                (Decision::Error, &self.body)
            }
            _ => panic!("unexpected status {}", self.status),
        }
    }
}
