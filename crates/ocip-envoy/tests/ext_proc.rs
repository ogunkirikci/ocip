use std::{pin::Pin, time::Duration};

use ocip_envoy::envoy::service::ext_proc::v3::{
    BodyResponse, HttpBody, ProcessingRequest, ProcessingResponse,
    external_processor_client::ExternalProcessorClient,
    external_processor_server::{ExternalProcessor, ExternalProcessorServer},
    processing_request, processing_response,
};
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};

struct Processor;

#[tonic::async_trait]
impl ExternalProcessor for Processor {
    type ProcessStream = Pin<Box<dyn Stream<Item = Result<ProcessingResponse, Status>> + Send>>;

    async fn process(
        &self,
        request: Request<Streaming<ProcessingRequest>>,
    ) -> Result<Response<Self::ProcessStream>, Status> {
        let responses = request.into_inner().map(|request| {
            let response = match request?.request {
                Some(processing_request::Request::RequestBody(_)) => {
                    processing_response::Response::RequestBody(BodyResponse::default())
                }
                Some(processing_request::Request::ResponseBody(_)) => {
                    processing_response::Response::ResponseBody(BodyResponse::default())
                }
                _ => return Err(Status::invalid_argument("expected a body")),
            };
            Ok(ProcessingResponse {
                response: Some(response),
                ..Default::default()
            })
        });
        Ok(Response::new(Box::pin(responses)))
    }
}

#[tokio::test]
async fn generated_process_exchanges_messages_before_client_half_close() {
    tokio::time::timeout(Duration::from_secs(5), exchange_messages())
        .await
        .expect("Process should deliver each response before the client closes its input");
}

async fn exchange_messages() {
    let (send, receive) = tokio::sync::mpsc::channel(1);
    let mut client = ExternalProcessorClient::new(ExternalProcessorServer::new(Processor));
    let mut responses = client
        .process(ReceiverStream::new(receive))
        .await
        .unwrap()
        .into_inner();
    for (request, expected) in [
        (
            processing_request::Request::RequestBody(HttpBody::default()),
            processing_response::Response::RequestBody(BodyResponse::default()),
        ),
        (
            processing_request::Request::ResponseBody(HttpBody::default()),
            processing_response::Response::ResponseBody(BodyResponse::default()),
        ),
    ] {
        send.send(ProcessingRequest {
            request: Some(request),
            ..Default::default()
        })
        .await
        .unwrap();
        assert_eq!(
            responses.message().await.unwrap().unwrap().response,
            Some(expected)
        );
    }
    drop(send);
    assert!(responses.message().await.unwrap().is_none());
}
