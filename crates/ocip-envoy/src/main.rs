use std::{env, error::Error, fs, io, path::PathBuf};

use ocip_client::Client;
use ocip_envoy::{BufferedProcessor, ObserveProcessor, StreamingProcessor};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, UnixListener},
};
use tokio_stream::{
    Stream, StreamExt,
    wrappers::{TcpListenerStream, UnixListenerStream},
};
use tonic::transport::{Server, server::Connected};

mod websocket;

fn main() -> Result<(), Box<dyn Error>> {
    let mut runtime = if env::var_os("OCIP_CURRENT_THREAD").is_some_and(|value| value == "1") {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    runtime.enable_all().build()?.block_on(run())
}

async fn run() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let usage = || {
        io::Error::other(
            "usage: ocip-envoy [--observe|--multipart-streaming|--file-streaming|--file-preview] <listen-address|unix:/socket-path> <ocip-https-endpoint> <ocip-server-name> <tls-directory> <request-policy> <response-policy>\n       ocip-envoy --websocket [--h2-listen <address>] <listen-address> <ocip-https-endpoint> <ocip-server-name> <tls-directory> <request-policy> <response-policy> <ws://upstream/path>",
        )
    };
    let (mode, args) = match args.as_slice() {
        [flag, tail @ ..]
            if matches!(
                flag.to_str(),
                Some(
                    "--observe"
                        | "--multipart-streaming"
                        | "--file-streaming"
                        | "--file-preview"
                        | "--websocket"
                )
            ) =>
        {
            (flag.to_str(), tail)
        }
        args => (None, args),
    };
    let (args, h2_address) = match args {
        [flag, address, tail @ ..] if mode == Some("--websocket") && flag == "--h2-listen" => {
            (tail, Some(address.to_str().ok_or_else(usage)?))
        }
        args => (args, None),
    };
    let (args, websocket_upstream) = if mode == Some("--websocket") {
        let (upstream, args) = args.split_last().ok_or_else(usage)?;
        (args, Some(upstream.to_str().ok_or_else(usage)?))
    } else {
        (args, None)
    };
    let [
        address,
        endpoint,
        server_name,
        directory,
        request_policy,
        response_policy,
    ] = args
    else {
        return Err(usage().into());
    };
    let address = address.to_str().ok_or_else(usage)?;
    let endpoint = endpoint.to_str().ok_or_else(usage)?;
    let server_name = server_name.to_str().ok_or_else(usage)?;
    let request_policy = request_policy.to_str().ok_or_else(usage)?;
    let response_policy = response_policy.to_str().ok_or_else(usage)?;
    if request_policy.is_empty() || response_policy.is_empty() {
        return Err(io::Error::other("request and response policies are required").into());
    }

    let directory = PathBuf::from(directory);
    let read = |file: &str| fs::read(directory.join(file));
    let client = Client::connect(
        endpoint.into(),
        server_name.into(),
        read("ca.pem")?,
        read("client-a.pem")?,
        read("client-a.key")?,
    )
    .await
    .map_err(|error| io::Error::other(format!("OCIP connection failed: {error:?}")))?;
    if let Some(upstream) = websocket_upstream {
        return websocket::serve(
            (address, h2_address),
            upstream,
            client,
            request_policy,
            response_policy,
            shutdown(),
        )
        .await;
    }
    if let Some(path) = address.strip_prefix("unix:") {
        let listener = UnixListener::bind(path)?;
        eprintln!("Envoy adapter listening on unix:{path}");
        let result = serve(
            UnixListenerStream::new(listener),
            mode,
            client,
            request_policy,
            response_policy,
        )
        .await;
        let cleanup = fs::remove_file(path);
        result?;
        cleanup?;
        return Ok(());
    }
    let listener = TcpListener::bind(address).await?;
    eprintln!("Envoy adapter listening on {}", listener.local_addr()?);

    let incoming = TcpListenerStream::new(listener).map(|accepted| {
        let socket = accepted?;
        socket.set_nodelay(true)?;
        Ok::<_, io::Error>(socket)
    });
    serve(incoming, mode, client, request_policy, response_policy).await
}

async fn serve<T>(
    incoming: impl Stream<Item = io::Result<T>>,
    mode: Option<&str>,
    client: Client,
    request_policy: &str,
    response_policy: &str,
) -> Result<(), Box<dyn Error>>
where
    T: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
{
    if mode == Some("--observe") {
        let processor = ObserveProcessor::new(client, request_policy, response_policy);
        let result = Server::builder()
            .add_service(processor.clone().into_service())
            .serve_with_incoming_shutdown(incoming, shutdown())
            .await;
        eprintln!("Envoy observation counters: {:?}", processor.stats());
        result?;
    } else if matches!(
        mode,
        Some("--multipart-streaming" | "--file-streaming" | "--file-preview")
    ) {
        let processor = match mode {
            Some("--file-preview") => {
                StreamingProcessor::file(client, request_policy, response_policy)
                    .with_file_preview()
            }
            Some("--file-streaming") => {
                StreamingProcessor::file(client, request_policy, response_policy)
            }
            _ => StreamingProcessor::new(client, request_policy),
        };
        Server::builder()
            .max_frame_size(64 * 1024)
            .initial_stream_window_size(512 * 1024)
            .initial_connection_window_size(4 * 1024 * 1024)
            .add_service(processor.into_service())
            .serve_with_incoming_shutdown(incoming, shutdown())
            .await?;
    } else {
        Server::builder()
            .add_service(
                BufferedProcessor::new(client, request_policy, response_policy).into_service(),
            )
            .serve_with_incoming_shutdown(incoming, shutdown())
            .await?;
    }
    Ok(())
}

async fn shutdown() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        eprintln!("shutdown signal unavailable: {error}");
    }
}
