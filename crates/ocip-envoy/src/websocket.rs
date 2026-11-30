//! Gateway-side WebSocket relay. OCIP receives complete application messages.

use std::{future::Future, io, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use ocip_client::{Client, Direction, MAX_BUFFERED_BODY_BYTES, Outcome};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config, client_async_with_config,
    tungstenite::{
        Message,
        client::IntoClientRequest,
        handshake::server::{ErrorResponse, Request, Response},
        http::{HeaderMap, StatusCode, Uri, header},
        protocol::{CloseFrame, WebSocketConfig, frame::coding::CloseCode},
    },
};

mod extended_connect;

const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONNECTIONS: usize = 64;

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type Socket = WebSocketStream<TcpStream>;

struct Relay {
    upstream: Uri,
    client: Client,
    request_policy: String,
    response_policy: String,
    tunnels: Arc<Semaphore>,
}

pub(crate) async fn serve(
    (address, h2_address): (&str, Option<&str>),
    upstream: &str,
    client: Client,
    request_policy: &str,
    response_policy: &str,
    shutdown: impl Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error>> {
    let upstream = upstream.parse::<Uri>()?;
    if upstream.scheme_str() != Some("ws") || upstream.host().is_none() {
        return Err(io::Error::other("WebSocket upstream must be a fixed ws:// URI").into());
    }
    let relay = Arc::new(Relay {
        upstream,
        client,
        request_policy: request_policy.into(),
        response_policy: response_policy.into(),
        tunnels: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
    });
    let http1 = TcpListener::bind(address).await?;
    let http2 = match h2_address {
        Some(address) => Some(TcpListener::bind(address).await?),
        None => None,
    };
    eprintln!(
        "Envoy WebSocket adapter listening on {}",
        http1.local_addr()?
    );
    if let Some(listener) = &http2 {
        eprintln!(
            "Envoy Extended CONNECT adapter listening on {}",
            listener.local_addr()?
        );
    }
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    tokio::pin!(shutdown);
    loop {
        let (accepted, http2) = tokio::select! {
            _ = &mut shutdown => return Ok(()),
            incoming = http1.accept() => (incoming, false),
            incoming = async {
                match &http2 {
                    Some(listener) => listener.accept().await,
                    None => std::future::pending().await,
                }
            } => (incoming, true),
        };
        let (socket, _) = accepted?;
        let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
            continue;
        };
        let relay = Arc::clone(&relay);
        tokio::spawn(async move {
            let _permit = permit;
            let result = if http2 {
                relay.h2_connection(socket).await
            } else {
                relay.connection(socket).await
            };
            if let Err(error) = result {
                eprintln!("WebSocket relay ended: {error}");
            }
        });
    }
}

fn websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(16 * 1024)
        .write_buffer_size(0)
        .max_write_buffer_size(2 * MAX_BUFFERED_BODY_BYTES)
        .max_message_size(Some(MAX_BUFFERED_BODY_BYTES))
        .max_frame_size(Some(MAX_BUFFERED_BODY_BYTES))
}

impl Relay {
    #[allow(clippy::result_large_err)] // Tungstenite fixes the callback error type.
    async fn connection(&self, incoming: TcpStream) -> Result<(), BoxError> {
        let target = self.upstream.path_and_query();
        let mut forwarded = HeaderMap::new();
        let mut downstream = timeout(
            IO_TIMEOUT,
            accept_hdr_async_with_config(
                incoming,
                |request: &Request, response: Response| {
                    if request.uri().path_and_query() != target
                        || request
                            .headers()
                            .contains_key(header::SEC_WEBSOCKET_PROTOCOL)
                    {
                        let mut rejected = ErrorResponse::new(Some(
                            "unsupported WebSocket route or subprotocol".into(),
                        ));
                        *rejected.status_mut() = StatusCode::BAD_REQUEST;
                        return Err(rejected);
                    }
                    forwarded = handshake_headers(request.headers());
                    Ok(response)
                },
                Some(websocket_config()),
            ),
        )
        .await??;
        let mut upstream = match timeout(IO_TIMEOUT, self.connect_upstream(forwarded)).await {
            Ok(Ok(upstream)) => upstream,
            _ => {
                close(&mut downstream, CloseCode::Error, "upstream unavailable").await;
                return Ok(());
            }
        };
        self.forward(&mut downstream, &mut upstream).await;
        Ok(())
    }

    async fn connect_upstream(&self, headers: HeaderMap) -> Result<Socket, BoxError> {
        let host = self.upstream.host().expect("validated upstream");
        let port = self.upstream.port_u16().unwrap_or(80);
        let stream = TcpStream::connect((host, port)).await?;
        let mut request = self.upstream.to_string().into_client_request()?;
        request.headers_mut().extend(headers);
        let (socket, _) =
            client_async_with_config(request, stream, Some(websocket_config())).await?;
        Ok(socket)
    }

    async fn forward(
        &self,
        downstream: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
        upstream: &mut Socket,
    ) {
        let mut client = self.client.clone();
        loop {
            let (event, direction) = tokio::select! {
                event = downstream.next() => (event, Direction::Request),
                event = upstream.next() => (event, Direction::Response),
            };
            let continuing = if direction == Direction::Request {
                forward_message(
                    downstream,
                    upstream,
                    event,
                    &mut client,
                    &self.request_policy,
                    direction,
                )
                .await
            } else {
                forward_message(
                    upstream,
                    downstream,
                    event,
                    &mut client,
                    &self.response_policy,
                    direction,
                )
                .await
            };
            if !continuing {
                return;
            }
        }
    }
}

fn handshake_headers(source: &HeaderMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for name in [header::ORIGIN, header::AUTHORIZATION, header::COOKIE] {
        for value in source.get_all(&name) {
            headers.append(name.clone(), value.clone());
        }
    }
    headers
}

async fn forward_message(
    source: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    target: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    event: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    client: &mut Client,
    policy: &str,
    direction: Direction,
) -> bool {
    let message = match event {
        Some(Ok(Message::Close(frame))) => {
            // Reading Close queues a reply on the source socket.
            let _ = timeout(IO_TIMEOUT, source.flush()).await;
            let _ = timeout(IO_TIMEOUT, target.send(Message::Close(frame))).await;
            return false;
        }
        Some(Ok(Message::Ping(_))) => {
            // Tungstenite queues the Pong. Flush it on the same hop.
            if matches!(timeout(IO_TIMEOUT, source.flush()).await, Ok(Ok(()))) {
                return true;
            }
            close(target, CloseCode::Error, "peer unavailable").await;
            return false;
        }
        Some(Ok(Message::Pong(_))) => return true,
        Some(Ok(message)) => message,
        Some(Err(_)) | None => {
            close(target, CloseCode::Error, "peer unavailable").await;
            return false;
        }
    };
    match inspect(client, message, policy, direction).await {
        Ok(Some(message)) => {
            if matches!(timeout(IO_TIMEOUT, target.send(message)).await, Ok(Ok(()))) {
                return true;
            }
            close(source, CloseCode::Error, "peer unavailable").await;
        }
        result => {
            let (code, reason) = match result {
                Ok(None) => (CloseCode::Policy, "message blocked"),
                _ => (CloseCode::Error, "inspection failed"),
            };
            tokio::join!(close(source, code, reason), close(target, code, reason));
        }
    }
    false
}

async fn inspect(
    client: &mut Client,
    message: Message,
    policy: &str,
    direction: Direction,
) -> Result<Option<Message>, BoxError> {
    let (content_type, bytes) = match &message {
        Message::Text(text) => ("text/plain", text.as_bytes()),
        Message::Binary(bytes) => ("application/octet-stream", bytes.as_ref()),
        _ => return Err(io::Error::other("expected a complete WebSocket message").into()),
    };
    let outcome = client
        .inspect_content(bytes, content_type, policy, direction)
        .await
        .map_err(|error| io::Error::other(format!("OCIP inspection failed: {error:?}")))?;
    match outcome {
        Outcome::Allow => Ok(Some(message)),
        Outcome::Block => Ok(None),
        Outcome::Modify(bytes) if message.is_text() => {
            Ok(Some(Message::Text(String::from_utf8(bytes)?.into())))
        }
        Outcome::Modify(_) => Err(io::Error::other("unexpected binary replacement").into()),
    }
}

async fn close(
    socket: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    code: CloseCode,
    reason: &'static str,
) {
    let _ = timeout(
        IO_TIMEOUT,
        socket.close(Some(CloseFrame {
            code,
            reason: reason.into(),
        })),
    )
    .await;
}
