use std::{env, error::Error, fs, io, path::PathBuf};

use ocip_client::Client;
use ocip_envoy::{BufferedProcessor, MultipartProcessor, ObserveProcessor};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args_os().skip(1).collect();
    let usage = || {
        io::Error::other(
            "usage: ocip-envoy [--observe|--multipart-streaming] <listen-address> <ocip-https-endpoint> <ocip-server-name> <tls-directory> <request-policy> <response-policy>",
        )
    };
    let (mode, args) = match args.as_slice() {
        [flag, tail @ ..] if flag == "--observe" || flag == "--multipart-streaming" => {
            (flag.to_str(), tail)
        }
        args => (None, args),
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
    let listener = TcpListener::bind(address).await?;
    eprintln!("Envoy adapter listening on {}", listener.local_addr()?);

    let incoming = TcpListenerStream::new(listener);
    if mode == Some("--observe") {
        let processor = ObserveProcessor::new(client, request_policy, response_policy);
        let result = Server::builder()
            .add_service(processor.clone().into_service())
            .serve_with_incoming_shutdown(incoming, shutdown())
            .await;
        eprintln!("Envoy observation counters: {:?}", processor.stats());
        result?;
    } else if mode == Some("--multipart-streaming") {
        Server::builder()
            .add_service(MultipartProcessor::new(client, request_policy).into_service())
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
