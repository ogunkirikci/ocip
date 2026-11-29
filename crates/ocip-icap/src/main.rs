mod wire;

use std::{env, error::Error, fs, io, path::PathBuf, sync::Arc, time::Duration};

use ocip_client::{
    Client, ClientError, Direction, ErrorReason, MAX_MULTIPART_STREAM_BYTES, Outcome,
    StreamingDecision, StreamingFailureKind,
};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::timeout,
};

use wire::{Failure, HttpMessage, Request, Service, Status};

const MAX_CONNECTIONS: usize = 64;
const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(45);

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let usage = || {
        io::Error::other(
            "usage: ocip-icap <listen-address> <ocip-https-endpoint> <ocip-server-name> <tls-directory> <request-policy> <response-policy>",
        )
    };
    let [
        address,
        endpoint,
        server_name,
        directory,
        request_policy,
        response_policy,
    ] = args.as_slice()
    else {
        return Err(usage().into());
    };
    let address = address.to_str().ok_or_else(usage)?;
    let endpoint = endpoint.to_str().ok_or_else(usage)?;
    let server_name = server_name.to_str().ok_or_else(usage)?;
    let policy = |value: &std::ffi::OsStr| -> io::Result<Arc<str>> {
        value
            .to_str()
            .filter(|value| !value.is_empty())
            .map(Arc::from)
            .ok_or_else(usage)
    };
    let request_policy = policy(request_policy)?;
    let response_policy = policy(response_policy)?;
    let directory = PathBuf::from(directory);
    let read = |file| fs::read(directory.join(file));
    let client = Client::connect(
        endpoint.into(),
        server_name.into(),
        read("ca.pem")?,
        read("client-a.pem")?,
        read("client-a.key")?,
    )
    .await
    .map_err(|error| io::Error::other(format!("OCIP connection failed: {error:?}")))?;

    let listener = TcpListener::bind(address).await?;
    eprintln!("ICAP bridge listening on {}", listener.local_addr()?);
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let stop = tokio::signal::ctrl_c();
    tokio::pin!(stop);

    loop {
        tokio::select! {
            result = &mut stop => return result.map_err(Into::into),
            accepted = listener.accept() => {
                let (socket, _) = accepted?;
                if let Ok(permit) = connections.clone().try_acquire_owned() {
                    let client = client.clone();
                    let request_policy = request_policy.clone();
                    let response_policy = response_policy.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        serve(socket, client, &request_policy, &response_policy).await;
                    });
                }
            }
        }
    }
}

async fn serve(socket: TcpStream, mut client: Client, request_policy: &str, response_policy: &str) {
    let mut io = BufReader::new(socket);
    loop {
        let result = timeout(TRANSACTION_TIMEOUT, async {
            match transact(&mut io, &mut client, request_policy, response_policy).await {
                Ok(keep_open) => Ok(keep_open),
                Err(Failure::Reject(status)) => {
                    wire::reply(io.get_mut(), status, true, "null-body=0", "", b"", None).await?;
                    Ok(false)
                }
                Err(error) => Err(error),
            }
        })
        .await;
        if !matches!(result, Ok(Ok(true))) {
            break;
        }
    }
}

async fn transact(
    io: &mut BufReader<TcpStream>,
    client: &mut Client,
    request_policy: &str,
    response_policy: &str,
) -> Result<bool, Failure> {
    let Some(request) = Request::read(io).await? else {
        return Ok(false);
    };
    let Request { service, close, .. } = request;
    if request.options {
        wire::options(io.get_mut(), service, close, MAX_CONNECTIONS).await?;
        return Ok(!close);
    }

    let head = wire::read_encapsulated(io, &request).await?;
    let message = HttpMessage::parse(&head, &request)?;
    let (direction, policy) = match service {
        Service::Request => (Direction::Request, request_policy),
        Service::Response => (Direction::Response, response_policy),
    };
    if message.streams_multipart(&request) {
        return stream_multipart(io, client, &request, &message, policy, direction).await;
    }
    let (body, preview_completed) = wire::read_body(io, &request, &message).await?;
    let outcome = client
        .inspect_content(&body, message.content_type, policy, direction)
        .await
        .map_err(|error| {
            if error == ClientError::Inspection(ErrorReason::InvalidContent) {
                Status::UnsupportedType
            } else {
                eprintln!("OCIP inspection failed: {error:?}");
                Status::BadGateway
            }
        })?;

    let socket = io.get_mut();
    match outcome {
        Outcome::Allow if request.allow_204 || preview_completed => {
            wire::reply(
                socket,
                Status::NoContent,
                close,
                "null-body=0",
                "",
                b"",
                None,
            )
            .await?;
        }
        Outcome::Allow => {
            wire::http_reply(
                socket,
                close,
                service,
                message.raw,
                request.has_body.then_some(body.as_slice()),
            )
            .await?;
        }
        Outcome::Block => block(socket, close).await?,
        Outcome::Modify(body) => {
            let head = message.replacement_head(service, body.len())?;
            wire::http_reply(socket, close, service, &head, Some(&body)).await?;
        }
    }
    Ok(!close)
}

async fn stream_multipart(
    io: &mut BufReader<TcpStream>,
    client: &mut Client,
    request: &Request,
    message: &HttpMessage<'_>,
    policy: &str,
    direction: Direction,
) -> Result<bool, Failure> {
    let mut staged =
        tokio::fs::File::from_std(tempfile::tempfile().map_err(|_| Status::BadGateway)?);
    let (input, writer) = tokio::io::duplex(16 * 1024);
    let (outcome, complete_preview) = {
        let feed = wire::transfer_body(io, request, message, writer, MAX_MULTIPART_STREAM_BYTES);
        let inspect = client.inspect_multipart_streaming(
            input,
            &mut staged,
            message.content_type,
            policy,
            direction,
        );
        let finish = |result: Result<_, ocip_client::StreamingFailure>| {
            result.map_err(|failure| match failure.kind {
                StreamingFailureKind::Session(ClientError::Inspection(
                    ErrorReason::InvalidContent,
                )) => Status::UnsupportedType,
                StreamingFailureKind::Session(
                    ClientError::SizeLimit
                    | ClientError::Rpc {
                        reason: Some(ocip_client::RpcReason::SizeLimit),
                        ..
                    },
                ) => Status::TooLarge,
                _ => {
                    eprintln!("OCIP streaming inspection failed: {:?}", failure.kind);
                    Status::BadGateway
                }
            })
        };
        tokio::pin!(feed, inspect);
        tokio::select! {
            biased;
            sent = &mut feed => {
                let preview = sent?;
                (finish(inspect.await)?, preview)
            }
            outcome = &mut inspect => (finish(outcome)?, feed.await?),
        }
    };

    let socket = io.get_mut();
    match outcome.decision {
        StreamingDecision::Block => block(socket, request.close).await?,
        StreamingDecision::Allow if request.allow_204 || complete_preview => {
            wire::reply(
                socket,
                Status::NoContent,
                request.close,
                "null-body=0",
                "",
                b"",
                None,
            )
            .await?;
        }
        StreamingDecision::Allow | StreamingDecision::Modify => {
            staged.flush().await.map_err(|_| Status::BadGateway)?;
            staged.rewind().await.map_err(|_| Status::BadGateway)?;
            let bytes = outcome.output_bytes as usize;
            if staged
                .metadata()
                .await
                .map_err(|_| Status::BadGateway)?
                .len()
                != bytes as u64
            {
                return Err(Status::BadGateway.into());
            }
            let updated;
            let head = if outcome.decision == StreamingDecision::Modify {
                updated = message.replacement_head(request.service, bytes)?;
                &updated
            } else {
                message.raw
            };
            wire::replay(socket, request.close, request.service, head, staged).await?;
        }
    }
    Ok(!request.close)
}

async fn block(socket: &mut TcpStream, close: bool) -> io::Result<()> {
    wire::http_reply(
        socket,
        close,
        Service::Response,
        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nCache-Control: no-store\r\n\r\n",
        None,
    )
    .await
}
