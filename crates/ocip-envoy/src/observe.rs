use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

use ocip_client::{Client, Direction, MAX_BODY_BYTES, ObservationStats, Observer};
use ocip_core::inspection::is_plain_utf8_media_type;
use tokio::sync::Semaphore;
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use crate::envoy::service::ext_proc::v3::{
    HttpBody, HttpHeaders, ProcessingRequest, ProcessingResponse,
    external_processor_server::{ExternalProcessor, ExternalProcessorServer},
    processing_request::Request as Event,
};
use crate::processor::{MAX_MESSAGE_BYTES, read_length, set_once};

const MAX_OBSERVATION_STREAMS: usize = 64;

#[derive(Clone)]
pub struct ObserveProcessor {
    shared: Arc<Shared>,
}

struct Shared {
    sink: Box<dyn SampleSink>,
    streams: Semaphore,
    discarded_samples: AtomicU64,
    rejected_streams: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ObserveProcessorStats {
    pub observation: ObservationStats,
    /// Unsupported, invalid, oversized or incomplete samples.
    pub discarded_samples: u64,
    pub rejected_streams: u64,
}

impl ObserveProcessor {
    /// Creates one bounded worker with a separate policy for each HTTP direction.
    pub fn new(client: Client, request_policy: &str, response_policy: &str) -> Self {
        let sink = client.start_directional_observer(request_policy, response_policy);
        Self::with_sink(sink, MAX_OBSERVATION_STREAMS)
    }

    fn with_sink(sink: impl SampleSink + 'static, max_streams: usize) -> Self {
        Self {
            shared: Arc::new(Shared {
                sink: Box::new(sink),
                streams: Semaphore::new(max_streams),
                discarded_samples: AtomicU64::new(0),
                rejected_streams: AtomicU64::new(0),
            }),
        }
    }

    pub fn into_service(self) -> ExternalProcessorServer<Self> {
        ExternalProcessorServer::new(self)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
    }

    pub fn stats(&self) -> ObserveProcessorStats {
        ObserveProcessorStats {
            observation: self.shared.sink.stats(),
            discarded_samples: self.shared.discarded_samples.load(Relaxed),
            rejected_streams: self.shared.rejected_streams.load(Relaxed),
        }
    }
}

trait SampleSink: Send + Sync {
    fn submit(&self, direction: Direction, body: &[u8]);
    fn stats(&self) -> ObservationStats;
}

impl SampleSink for Observer {
    fn submit(&self, direction: Direction, body: &[u8]) {
        self.try_sample(body, direction);
    }

    fn stats(&self) -> ObservationStats {
        Observer::stats(self)
    }
}

#[tonic::async_trait]
impl ExternalProcessor for ObserveProcessor {
    type ProcessStream = Pin<Box<dyn Stream<Item = Result<ProcessingResponse, Status>> + Send>>;

    async fn process(
        &self,
        request: Request<Streaming<ProcessingRequest>>,
    ) -> Result<Response<Self::ProcessStream>, Status> {
        let shared = Arc::clone(&self.shared);
        let inbound = request.into_inner();
        let stream: Self::ProcessStream = Box::pin(async_stream::stream! {
            if let Err(error) = collect(&shared, inbound).await {
                yield Err(error);
            }
        });
        Ok(Response::new(stream))
    }
}

async fn collect(shared: &Shared, mut inbound: Streaming<ProcessingRequest>) -> Result<(), Status> {
    let _permit = shared.streams.try_acquire().map_err(|_| {
        shared.rejected_streams.fetch_add(1, Relaxed);
        Status::resource_exhausted("observation stream limit")
    })?;
    let mut request = Sample::new(shared, Direction::Request);
    let mut response = Sample::new(shared, Direction::Response);
    while let Some(message) = inbound.message().await? {
        if !message.observability_mode {
            return Err(Status::failed_precondition(
                "expected an observation stream",
            ));
        }
        if message.protocol_config.is_some()
            || message.flow_control_init.is_some()
            || message.client_window_update.is_some()
        {
            return Err(Status::invalid_argument(
                "unsupported observation protocol options",
            ));
        }
        match message.request {
            Some(Event::RequestHeaders(headers)) => request.headers(headers),
            Some(Event::ResponseHeaders(headers)) => response.headers(headers),
            Some(Event::RequestBody(body)) => request.body(body),
            Some(Event::ResponseBody(body)) => response.body(body),
            Some(Event::RequestTrailers(_)) => request.trailers(),
            Some(Event::ResponseTrailers(_)) => response.trailers(),
            None => return Err(Status::invalid_argument("missing observation event")),
        }
        if request.finished() && response.finished() {
            break;
        }
    }
    Ok(())
}

enum State {
    WaitingForHeaders,
    Collecting {
        expected_length: Option<usize>,
        bytes: Vec<u8>,
    },
    Finished,
}

struct Sample<'a> {
    state: State,
    shared: &'a Shared,
    direction: Direction,
}

impl<'a> Sample<'a> {
    fn new(shared: &'a Shared, direction: Direction) -> Self {
        Self {
            state: State::WaitingForHeaders,
            shared,
            direction,
        }
    }

    fn finished(&self) -> bool {
        matches!(self.state, State::Finished)
    }

    fn discard(&mut self) {
        if !self.finished() {
            self.shared.discarded_samples.fetch_add(1, Relaxed);
            self.state = State::Finished;
        }
    }

    fn headers(&mut self, headers: HttpHeaders) {
        if !matches!(self.state, State::WaitingForHeaders) {
            self.discard();
            return;
        }
        let Some(expected_length) = profile_length(&headers) else {
            self.discard();
            return;
        };
        self.state = State::Collecting {
            expected_length,
            bytes: Vec::new(),
        };
        if headers.end_of_stream {
            self.finish();
        }
    }

    fn body(&mut self, body: HttpBody) {
        let State::Collecting {
            expected_length,
            bytes,
        } = &mut self.state
        else {
            self.discard();
            return;
        };
        let limit = expected_length.unwrap_or(MAX_BODY_BYTES);
        if body.body.len() > limit - bytes.len()
            || body.end_of_stream_without_message
            || body.grpc_message_compressed
            || body.drain_complete
        {
            self.discard();
            return;
        }
        if bytes.is_empty() && !body.body.is_empty() && bytes.try_reserve_exact(limit).is_err() {
            self.discard();
            return;
        }
        bytes.extend_from_slice(&body.body);
        if body.end_of_stream {
            self.finish();
        }
    }

    fn trailers(&mut self) {
        if matches!(self.state, State::Collecting { .. }) {
            self.finish();
        } else {
            self.discard();
        }
    }

    fn finish(&mut self) {
        let State::Collecting {
            expected_length,
            bytes,
        } = std::mem::replace(&mut self.state, State::Finished)
        else {
            return;
        };
        if expected_length.is_some_and(|length| bytes.len() != length)
            || std::str::from_utf8(&bytes).is_err()
        {
            self.shared.discarded_samples.fetch_add(1, Relaxed);
            return;
        }
        self.shared.sink.submit(self.direction, &bytes);
    }
}

impl Drop for Sample<'_> {
    fn drop(&mut self) {
        if matches!(self.state, State::Collecting { .. }) {
            self.discard();
        }
    }
}

fn profile_length(headers: &HttpHeaders) -> Option<Option<usize>> {
    let mut length = None;
    let mut content_type = None;
    let mut encoding = None;
    if let Some(map) = &headers.headers {
        for header in &map.headers {
            if header.key.eq_ignore_ascii_case("content-length") {
                set_once(&mut length, header).ok()?;
            } else if header.key.eq_ignore_ascii_case("content-type") {
                set_once(&mut content_type, header).ok()?;
            } else if header.key.eq_ignore_ascii_case("content-encoding") {
                set_once(&mut encoding, header).ok()?;
            }
        }
    }
    if !content_type.map_or(headers.end_of_stream, is_plain_utf8_media_type)
        || encoding.is_some_and(|value| !value.eq_ignore_ascii_case("identity"))
    {
        return None;
    }
    length
        .map(|value| read_length(value, MAX_BODY_BYTES))
        .transpose()
        .ok()
}

#[cfg(test)]
mod tests;
