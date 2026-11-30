use std::{path::Path, process::Command, time::Duration};

use ocip_client::Client;
use ocip_envoy::{
    BufferedProcessor, ObserveProcessor,
    envoy::{
        config::core::v3::{HeaderMap, HeaderValue},
        service::ext_proc::v3::{
            HttpBody, HttpHeaders, ProcessingRequest, body_mutation::Mutation,
            external_processor_client::ExternalProcessorClient, processing_request,
            processing_response,
        },
    },
};
use ocip_server::InspectionService;
use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::iter;
use tonic::transport::{Certificate, Identity};

#[tokio::test]
async fn buffered_adapter_uses_the_ocip_sdk_over_mtls() {
    tokio::time::timeout(Duration::from_secs(10), exchange_over_mtls())
        .await
        .expect("OCIP mTLS exchange and shutdown should finish");
}

async fn exchange_over_mtls() {
    let (backend, stop, server) = start_backend().await;

    use processing_request::Request::*;
    use processing_response::Response;

    let headers = |content_type: &str, length: usize| HttpHeaders {
        headers: Some(HeaderMap {
            headers: [
                ("content-type", content_type),
                ("content-length", &length.to_string()),
            ]
            .into_iter()
            .map(|(key, value)| HeaderValue {
                key: key.into(),
                raw_value: value.as_bytes().into(),
                ..Default::default()
            })
            .collect(),
        }),
        ..Default::default()
    };
    let body = |bytes: &[u8]| HttpBody {
        body: prost::bytes::Bytes::copy_from_slice(bytes),
        end_of_stream: true,
        ..Default::default()
    };
    let processor = BufferedProcessor::new(backend, "test-mask", "test-block");
    let mut client = ExternalProcessorClient::new(processor.into_service());
    let json = format!(r#"{{"pad":"{}","body":"a\u00e9b"}}"#, "j".repeat(16 * 1024));
    let masked = json.replace(r"\u00e9", "X");
    let binary = vec![0xff; 16 * 1024];
    let multipart_type = "multipart/form-data; boundary=OCIP-Upload";
    let multipart = |title: &[u8]| {
        [
            b"--OCIP-Upload\r\nContent-Disposition: form-data; name=\"title\"\r\n\r\n".as_slice(),
            title,
            b"\r\n--OCIP-Upload\r\nContent-Disposition: form-data; name=\"file\"; filename=\"test.bin\"\r\n\r\n",
            binary.as_slice(),
            b"\r\n--OCIP-Upload--\r\n",
        ].concat()
    };
    let upload = multipart("aéb".as_bytes());
    let masked_upload = multipart(b"aXb");
    for (request_type, request_body, expected, response_type, response_body) in [
        (
            "text/plain",
            "aéb".as_bytes(),
            b"aXb".as_slice(),
            "text/plain",
            "réply".as_bytes(),
        ),
        (
            "application/json",
            json.as_bytes(),
            masked.as_bytes(),
            "application/octet-stream",
            binary.as_slice(),
        ),
        (
            multipart_type,
            upload.as_slice(),
            masked_upload.as_slice(),
            multipart_type,
            upload.as_slice(),
        ),
    ] {
        let mut results = client
            .process(iter(
                [
                    RequestHeaders(headers(request_type, request_body.len())),
                    RequestBody(body(request_body)),
                    ResponseHeaders(headers(response_type, response_body.len())),
                    ResponseBody(body(response_body)),
                ]
                .map(|request| ProcessingRequest {
                    request: Some(request),
                    ..Default::default()
                }),
            ))
            .await
            .unwrap()
            .into_inner();

        assert!(matches!(
            results.message().await.unwrap().unwrap().response,
            Some(Response::RequestHeaders(_))
        ));
        let Some(Response::RequestBody(request)) =
            results.message().await.unwrap().unwrap().response
        else {
            panic!("expected a request body replacement");
        };
        let request = request.response.unwrap();
        assert_eq!(
            request.body_mutation.unwrap().mutation,
            Some(Mutation::Body(expected.to_vec()))
        );
        assert_eq!(
            request.header_mutation.unwrap().set_headers[0]
                .header
                .as_ref()
                .unwrap()
                .raw_value,
            expected.len().to_string().as_bytes()
        );
        assert!(matches!(
            results.message().await.unwrap().unwrap().response,
            Some(Response::ResponseHeaders(_))
        ));
        let Some(Response::ImmediateResponse(response)) =
            results.message().await.unwrap().unwrap().response
        else {
            panic!("expected the response body to be blocked");
        };
        assert_eq!(response.status.unwrap().code, 403);
        assert!(response.body.is_empty());
        assert!(results.message().await.unwrap().is_none());
    }
    drop(client);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

async fn start_backend() -> (
    Client,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("https://{}", listener.local_addr().unwrap());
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
    let read = |file: &str| std::fs::read(certs.path().join(file)).unwrap();
    let ca = read("ca.pem");
    let identity = Identity::from_pem(read("server.pem"), read("server.key"));
    let service = InspectionService::local_demo().unwrap();
    let (stop, stopped) = oneshot::channel();
    let root = Certificate::from_pem(&ca);
    let server = tokio::spawn(service.serve(listener, identity, root, async move {
        let _ = stopped.await;
    }));
    let backend = Client::connect(
        endpoint,
        "localhost".into(),
        ca,
        read("client-a.pem"),
        read("client-a.key"),
    )
    .await
    .unwrap();

    (backend, stop, server)
}

#[tokio::test]
async fn observation_adapter_uses_directional_policies_without_replying() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (backend, stop, server) = start_backend().await;
        let processor = ObserveProcessor::new(backend, "test-mask", "test-block");
        let mut client = ExternalProcessorClient::new(processor.clone().into_service());
        let headers = HttpHeaders {
            headers: Some(HeaderMap {
                headers: vec![HeaderValue {
                    key: "content-type".into(),
                    raw_value: b"text/plain".to_vec(),
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        let body = HttpBody {
            body: prost::bytes::Bytes::from_static("aéb".as_bytes()),
            end_of_stream: true,
            ..Default::default()
        };
        use processing_request::Request::*;
        let messages = [
            RequestHeaders(headers.clone()),
            RequestBody(body.clone()),
            ResponseHeaders(headers),
            ResponseBody(body),
        ]
        .map(|request| ProcessingRequest {
            observability_mode: true,
            request: Some(request),
            ..Default::default()
        });
        let mut reply = client.process(iter(messages)).await.unwrap().into_inner();
        assert!(reply.message().await.unwrap().is_none());
        loop {
            let stats = processor.stats();
            assert_eq!(stats.discarded_samples, 0);
            assert_eq!(stats.observation.failed, 0);
            if stats.observation.would_modify == 1 && stats.observation.would_block == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        drop((client, processor));
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .expect("observe both directions over mTLS");
}
