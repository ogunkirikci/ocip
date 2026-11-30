mod wire;

use std::{
    env,
    error::Error,
    fs, io,
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use ocip_client::{
    Client, ClientError, ContentEncoding, Direction, EncodingError, ErrorReason,
    MAX_BINARY_CHUNK_BYTES, MAX_BINARY_STREAM_BYTES, MAX_BUFFERED_BODY_BYTES, Outcome,
    StreamingDecision, StreamingFailureKind, StreamingOutcome,
};
use tokio::{
    io::{AsyncSeekExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::timeout,
};

use wire::{Failure, HttpMessage, Request, Service, Status};

const MAX_CONNECTIONS: usize = 64;
const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(45);
static PROFILE: OnceLock<bool> = OnceLock::new();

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
                if let Err(error) = socket.set_nodelay(true) {
                    eprintln!("cannot configure ICAP connection: {error}");
                    continue;
                }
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
    if message.streams_binary(&request) {
        if message.is_identity_file() {
            return stream_file(io, client, &request, &message, policy, direction).await;
        }
        return stream_binary(io, client, &request, &message, policy, direction).await;
    }
    let (body, preview_completed) = wire::read_body(io, &request, &message).await?;
    let mut decoded = Vec::new();
    let inspected = if request.has_body && message.encoding != ContentEncoding::Identity {
        message
            .encoding
            .decode(body.as_slice(), &mut decoded, MAX_BUFFERED_BODY_BYTES)
            .await
            .map_err(encoding_status)?;
        &decoded
    } else {
        &body
    };
    let outcome = client
        .inspect_content(inspected, message.content_type, policy, direction)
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
            let body = if message.encoding == ContentEncoding::Identity {
                body
            } else {
                let mut encoded = Vec::new();
                message
                    .encoding
                    .encode(body.as_slice(), &mut encoded, MAX_BUFFERED_BODY_BYTES)
                    .await
                    .map_err(encoding_status)?;
                encoded
            };
            let head = message.replacement_head(service, body.len())?;
            wire::http_reply(socket, close, service, &head, Some(&body)).await?;
        }
    }
    Ok(!close)
}

fn encoding_status(error: EncodingError) -> Status {
    match error {
        EncodingError::Invalid => Status::BadRequest,
        EncodingError::SizeLimit => Status::TooLarge,
        EncodingError::Io(_) => Status::BadGateway,
    }
}

async fn stream_binary(
    io: &mut BufReader<TcpStream>,
    client: &mut Client,
    request: &Request,
    message: &HttpMessage<'_>,
    policy: &str,
    direction: Direction,
) -> Result<bool, Failure> {
    let profile = start_profile();
    let mut staged = staging_file()?;
    let mut original = None;
    let (outcome, complete_preview) = if message.encoding != ContentEncoding::Identity {
        let mut encoded = staging_file()?;
        let preview = wire::transfer_body(
            io,
            request,
            message,
            &mut encoded,
            None,
            MAX_BINARY_STREAM_BYTES,
        )
        .await?;
        rewind(&mut encoded).await?;
        let mut decoded = staging_file()?;
        message
            .encoding
            .decode(&mut encoded, &mut decoded, MAX_BINARY_STREAM_BYTES)
            .await
            .map_err(encoding_status)?;
        rewind(&mut decoded).await?;
        let outcome = client
            .inspect_binary_streaming(
                decoded,
                &mut staged,
                message.content_type,
                policy,
                direction,
            )
            .await
            .map_err(streaming_status)?;
        original = Some(encoded);
        (outcome, preview)
    } else {
        let (input, writer) = tokio::io::duplex(MAX_BINARY_CHUNK_BYTES);
        let feed = wire::transfer_body(io, request, message, writer, None, MAX_BINARY_STREAM_BYTES);
        let inspect = client.inspect_binary_streaming(
            input,
            &mut staged,
            message.content_type,
            policy,
            direction,
        );
        tokio::pin!(feed, inspect);
        tokio::select! {
            biased;
            sent = &mut feed => {
                let preview = sent?;
                (inspect.await.map_err(streaming_status)?, preview)
            }
            outcome = &mut inspect => (outcome.map_err(streaming_status)?, feed.await?),
        }
    };

    let inspected = profile.map(|start| start.elapsed());
    let bytes = outcome.output_bytes;
    let reply_path = if outcome.decision == StreamingDecision::Allow
        && (request.allow_204 || complete_preview)
    {
        "204"
    } else {
        "body"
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
            let decision = outcome.decision;
            let (staged, bytes) = replay_body(message.encoding, outcome, staged, original).await?;
            let updated;
            let head = if decision == StreamingDecision::Modify {
                updated = message.replacement_head(request.service, bytes)?;
                &updated
            } else {
                message.raw
            };
            wire::replay(socket, request.close, request.service, head, staged).await?;
        }
    }
    record_profile(profile, inspected, bytes, reply_path);
    Ok(!request.close)
}

async fn stream_file(
    io: &mut BufReader<TcpStream>,
    client: &mut Client,
    request: &Request,
    message: &HttpMessage<'_>,
    policy: &str,
    direction: Direction,
) -> Result<bool, Failure> {
    let profile = start_profile();
    let mut staged = if request.allow_204 {
        None
    } else {
        Some(BufWriter::with_capacity(
            4 * MAX_BINARY_CHUNK_BYTES,
            staging_file()?,
        ))
    };
    let (input, writer) = tokio::io::duplex(MAX_BINARY_CHUNK_BYTES);
    let retained = staged
        .as_mut()
        .map(|file| file as &mut (dyn AsyncWrite + Unpin + Send));
    let (complete_preview, outcome) = tokio::try_join!(
        wire::transfer_body(
            io,
            request,
            message,
            writer,
            retained,
            MAX_BINARY_STREAM_BYTES
        ),
        async {
            client
                .inspect_file_retaining_original(input, message.content_type, policy, direction)
                .await
                .map_err(|error| streaming_status(error).into())
        },
    )?;
    let inspected = profile.map(|start| start.elapsed());
    let socket = io.get_mut();
    let reply_path = match outcome.decision {
        StreamingDecision::Block => {
            block(socket, request.close).await?;
            "block"
        }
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
            "204"
        }
        StreamingDecision::Allow => {
            let mut staged = staged.ok_or(Status::BadGateway)?;
            staged.flush().await?;
            let mut file = staged.into_inner();
            rewind(&mut file).await?;
            wire::replay(socket, request.close, request.service, message.raw, file).await?;
            "body"
        }
        StreamingDecision::Modify => return Err(Status::BadGateway.into()),
    };
    record_profile(profile, inspected, outcome.output_bytes, reply_path);
    Ok(!request.close)
}

fn start_profile() -> Option<Instant> {
    (*PROFILE.get_or_init(|| env::var_os("OCIP_PROFILE").is_some())).then(Instant::now)
}

fn record_profile(
    start: Option<Instant>,
    inspected: Option<Duration>,
    bytes: u64,
    reply_path: &str,
) {
    if let (Some(start), Some(inspected)) = (start, inspected) {
        eprintln!(
            "OCIP_PROFILE bridge scan_us={} reply_us={} output_bytes={} reply={reply_path}",
            inspected.as_micros(),
            (start.elapsed() - inspected).as_micros(),
            bytes
        );
    }
}

fn staging_file() -> Result<tokio::fs::File, Status> {
    tempfile::tempfile()
        .map(tokio::fs::File::from_std)
        .map_err(|_| Status::BadGateway)
}

async fn rewind(file: &mut tokio::fs::File) -> Result<(), Status> {
    file.flush().await.map_err(|_| Status::BadGateway)?;
    file.rewind()
        .await
        .map(|_| ())
        .map_err(|_| Status::BadGateway)
}

async fn replay_body(
    encoding: ContentEncoding,
    outcome: StreamingOutcome,
    mut staged: tokio::fs::File,
    original: Option<tokio::fs::File>,
) -> Result<(tokio::fs::File, usize), Status> {
    rewind(&mut staged).await?;
    if staged
        .metadata()
        .await
        .map_err(|_| Status::BadGateway)?
        .len()
        != outcome.output_bytes
    {
        return Err(Status::BadGateway);
    }
    if let Some(mut encoded) = original {
        if outcome.decision == StreamingDecision::Allow {
            rewind(&mut encoded).await?;
            let bytes = encoded
                .metadata()
                .await
                .map_err(|_| Status::BadGateway)?
                .len();
            return Ok((encoded, bytes as usize));
        }
        let mut encoded = staging_file()?;
        let bytes = encoding
            .encode(staged, &mut encoded, MAX_BINARY_STREAM_BYTES)
            .await
            .map_err(encoding_status)?;
        rewind(&mut encoded).await?;
        return Ok((encoded, bytes as usize));
    }
    Ok((staged, outcome.output_bytes as usize))
}

fn streaming_status(failure: ocip_client::StreamingFailure) -> Status {
    match failure.kind {
        StreamingFailureKind::Session(ClientError::Inspection(ErrorReason::InvalidContent)) => {
            Status::UnsupportedType
        }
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
    }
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
