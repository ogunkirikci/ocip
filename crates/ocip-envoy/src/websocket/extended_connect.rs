use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use bytes::{Buf, Bytes};
use futures_util::StreamExt;
use h2::{RecvStream, SendStream, ext::Protocol, server::SendResponse};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        http::{Method, Request, Response, StatusCode, header},
        protocol::Role,
    },
};

use super::{BoxError, IO_TIMEOUT, MAX_CONNECTIONS, Relay, handshake_headers, websocket_config};

impl Relay {
    pub(super) async fn h2_connection(self: Arc<Self>, socket: TcpStream) -> Result<(), BoxError> {
        let mut connection = timeout(
            IO_TIMEOUT,
            h2::server::Builder::new()
                .enable_connect_protocol()
                .max_concurrent_streams(MAX_CONNECTIONS as u32)
                .handshake::<_, Bytes>(socket),
        )
        .await??;
        while let Some(stream) = connection.accept().await {
            let (request, mut response) = stream?;
            let Ok(permit) = Arc::clone(&self.tunnels).try_acquire_owned() else {
                respond(&mut response, StatusCode::SERVICE_UNAVAILABLE)?;
                continue;
            };
            let relay = Arc::clone(&self);
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(error) = relay.h2_tunnel(request, response).await {
                    eprintln!("WebSocket Extended CONNECT stream ended: {error}");
                }
            });
        }
        Ok(())
    }

    async fn h2_tunnel(
        &self,
        request: Request<RecvStream>,
        mut response: SendResponse<Bytes>,
    ) -> Result<(), BoxError> {
        if request.method() != Method::CONNECT
            || request.extensions().get::<Protocol>().map(Protocol::as_str) != Some("websocket")
            || request.uri().path_and_query() != self.upstream.path_and_query()
            || request
                .headers()
                .get(header::SEC_WEBSOCKET_VERSION)
                .is_none_or(|version| version != "13")
            || request.headers().contains_key(header::SEC_WEBSOCKET_KEY)
            || request
                .headers()
                .contains_key(header::SEC_WEBSOCKET_PROTOCOL)
            || request.body().is_end_stream()
        {
            respond(&mut response, StatusCode::BAD_REQUEST)?;
            return Ok(());
        }

        let headers = handshake_headers(request.headers());
        let mut upstream = match timeout(IO_TIMEOUT, self.connect_upstream(headers)).await {
            Ok(Ok(upstream)) => upstream,
            _ => {
                respond(&mut response, StatusCode::BAD_GATEWAY)?;
                return Ok(());
            }
        };
        let send = response.send_response(Response::new(()), false)?;
        let tunnel = Tunnel {
            recv: request.into_body(),
            send,
            pending: Bytes::new(),
        };
        let mut downstream =
            WebSocketStream::from_raw_socket(tunnel, Role::Server, Some(websocket_config())).await;
        self.forward(&mut downstream, &mut upstream).await;
        // Leave the tunnel open for the peer's Close reply before ending the HTTP/2 stream.
        let _ = timeout(IO_TIMEOUT, async {
            while let Some(Ok(message)) = downstream.next().await {
                if matches!(message, Message::Close(_)) {
                    break;
                }
            }
        })
        .await;
        downstream.get_mut().shutdown().await?;
        Ok(())
    }
}

fn respond(response: &mut SendResponse<Bytes>, status: StatusCode) -> Result<(), h2::Error> {
    let mut rejected = Response::new(());
    *rejected.status_mut() = status;
    response.send_response(rejected, true)?;
    Ok(())
}

/// Maps the DATA frames of a single Extended CONNECT stream to WebSocket I/O.
struct Tunnel {
    recv: RecvStream,
    send: SendStream<Bytes>,
    pending: Bytes,
}

impl AsyncRead for Tunnel {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        while self.pending.is_empty() {
            match ready!(self.recv.poll_data(context)) {
                Some(Ok(data)) => self.pending = data,
                Some(Err(error)) => return Poll::Ready(Err(io::Error::other(error))),
                None => return Poll::Ready(Ok(())),
            }
        }
        let size = self.pending.len().min(buffer.remaining());
        self.recv
            .flow_control()
            .release_capacity(size)
            .map_err(io::Error::other)?;
        buffer.put_slice(&self.pending[..size]);
        self.pending.advance(size);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Tunnel {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buffer.is_empty() {
            return Poll::Ready(Ok(0));
        }
        self.send.reserve_capacity(buffer.len());
        let mut capacity = self.send.capacity();
        while capacity == 0 {
            capacity = match ready!(self.send.poll_capacity(context)) {
                Some(Ok(capacity)) => capacity,
                Some(Err(error)) => return Poll::Ready(Err(io::Error::other(error))),
                None => return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            };
        }
        let size = buffer.len().min(capacity);
        self.send
            .send_data(Bytes::copy_from_slice(&buffer[..size]), false)
            .map_err(io::Error::other)?;
        Poll::Ready(Ok(size))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // The connection driver writes the DATA already queued by poll_write.
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(
            self.send
                .send_data(Bytes::new(), true)
                .map_err(io::Error::other),
        )
    }
}
