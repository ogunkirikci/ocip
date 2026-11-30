use std::{sync::Mutex, time::Duration};

use tokio::sync::{Notify, mpsc};
use tokio_stream::{iter, wrappers::ReceiverStream};
use tonic::Code;

use super::*;
use crate::envoy::{
    config::core::v3::{HeaderMap, HeaderValue},
    service::ext_proc::v3::{HttpTrailers, external_processor_client::ExternalProcessorClient},
};

#[derive(Clone, Default)]
struct Samples(Arc<SamplesState>);

#[derive(Default)]
struct SamplesState {
    records: Mutex<Vec<(Direction, Vec<u8>)>>,
    received: Notify,
}

impl SampleSink for Samples {
    fn submit(&self, direction: Direction, body: &[u8]) {
        self.0
            .records
            .lock()
            .unwrap()
            .push((direction, body.to_vec()));
        self.0.received.notify_one();
    }

    fn stats(&self) -> ObservationStats {
        Default::default()
    }
}

fn observation(request: Event) -> ProcessingRequest {
    ProcessingRequest {
        request: Some(request),
        observability_mode: true,
        ..Default::default()
    }
}

fn headers(end_of_stream: bool, values: &[(&str, &str)]) -> HttpHeaders {
    HttpHeaders {
        end_of_stream,
        headers: Some(HeaderMap {
            headers: values
                .iter()
                .map(|(key, value)| HeaderValue {
                    key: (*key).into(),
                    raw_value: value.as_bytes().to_vec(),
                    ..Default::default()
                })
                .collect(),
        }),
        ..Default::default()
    }
}

fn body(bytes: &[u8], end_of_stream: bool) -> HttpBody {
    HttpBody {
        body: prost::bytes::Bytes::copy_from_slice(bytes),
        end_of_stream,
        ..Default::default()
    }
}

#[tokio::test]
async fn samples_complete_interleaved_directions_without_emitting_responses() {
    let samples = Samples::default();
    let processor = ObserveProcessor::with_sink(samples.clone(), 1);
    let mut client = ExternalProcessorClient::new(processor.clone().into_service());
    let messages = [
        Event::RequestHeaders(headers(
            false,
            &[
                ("content-type", "text/plain; charset=UTF-8"),
                ("Content-Length", "4"),
            ],
        )),
        Event::RequestBody(body(b"a\xc3", false)),
        Event::ResponseHeaders(headers(
            false,
            &[
                ("content-type", "text/plain"),
                ("content-encoding", "identity"),
            ],
        )),
        Event::ResponseBody(body(b"reply", false)),
        Event::RequestBody(body(b"\xa9b", true)),
        Event::ResponseTrailers(HttpTrailers::default()),
    ];
    let mut responses = client
        .process(iter(messages.map(observation)))
        .await
        .unwrap()
        .into_inner();
    assert!(responses.message().await.unwrap().is_none());
    assert_eq!(
        *samples.0.records.lock().unwrap(),
        [
            (Direction::Request, "aéb".as_bytes().to_vec()),
            (Direction::Response, b"reply".to_vec())
        ]
    );
    assert_eq!(processor.stats().discarded_samples, 0);
}

#[tokio::test]
async fn discards_oversized_invalid_and_unfinished_samples_without_a_reply() {
    let samples = Samples::default();
    let processor = ObserveProcessor::with_sink(samples.clone(), 1);
    let mut client = ExternalProcessorClient::new(processor.clone().into_service());
    let messages = [
        Event::RequestHeaders(headers(false, &[("content-type", "text/plain")])),
        Event::RequestBody(body(&[b'a'; MAX_BODY_BYTES], false)),
        Event::RequestBody(body(b"x", false)),
        Event::ResponseHeaders(headers(false, &[("content-type", "text/plain")])),
        Event::ResponseBody(body(b"unterminated", false)),
    ];
    let mut responses = client
        .process(iter(messages.map(observation)))
        .await
        .unwrap()
        .into_inner();
    assert!(responses.message().await.unwrap().is_none());
    assert_eq!(processor.stats().discarded_samples, 2);

    let messages = [
        Event::RequestHeaders(headers(
            false,
            &[("content-type", "text/plain"), ("content-encoding", "gzip")],
        )),
        Event::RequestBody(body(b"compressed", true)),
        Event::ResponseHeaders(headers(false, &[("content-type", "text/plain")])),
        Event::ResponseBody(body(b"\xc3", true)),
    ];
    let mut responses = client
        .process(iter(messages.map(observation)))
        .await
        .unwrap()
        .into_inner();
    assert!(responses.message().await.unwrap().is_none());
    assert_eq!(processor.stats().discarded_samples, 4);
    assert!(samples.0.records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rejects_an_enforcement_callback_sent_to_the_observer() {
    let samples = Samples::default();
    let mut client = ExternalProcessorClient::new(
        ObserveProcessor::with_sink(samples.clone(), 1).into_service(),
    );
    let mut message = observation(Event::RequestHeaders(headers(true, &[])));
    message.observability_mode = false;
    let mut responses = client.process(iter([message])).await.unwrap().into_inner();
    assert_eq!(
        responses.message().await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert!(samples.0.records.lock().unwrap().is_empty());
}

#[tokio::test]
async fn refuses_excess_streams_and_releases_the_slot_on_close() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let samples = Samples::default();
        let processor = ObserveProcessor::with_sink(samples.clone(), 1);
        let mut client = ExternalProcessorClient::new(processor.clone().into_service());
        let (send, receive) = mpsc::channel(1);
        let request = observation(Event::RequestHeaders(headers(true, &[])));
        let mut first = client.process(ReceiverStream::new(receive)).await.unwrap().into_inner();
        send.send(request.clone()).await.unwrap();
        {
            let first_wait = first.message();
            tokio::pin!(first_wait);
            tokio::select! {
                result = &mut first_wait => panic!("stream closed before the response direction: {result:?}"),
                () = samples.0.received.notified() => {}
            }
        }
        let mut excess = client.process(iter([request.clone()])).await.unwrap().into_inner();
        assert_eq!(excess.message().await.unwrap_err().code(), Code::ResourceExhausted);
        assert_eq!(processor.stats().rejected_streams, 1);

        drop(send);
        assert!(first.message().await.unwrap().is_none());
        let mut third = client.process(iter([request])).await.unwrap().into_inner();
        assert!(third.message().await.unwrap().is_none());
        assert_eq!(samples.0.records.lock().unwrap().len(), 2);
    }).await.unwrap();
}
