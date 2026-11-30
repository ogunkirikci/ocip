use std::{env, error::Error, fs, io, path::PathBuf};

use ocip_server::InspectionService;
use tokio::net::TcpListener;
use tonic::transport::{Certificate, Identity};

fn main() -> Result<(), Box<dyn Error>> {
    let mut runtime = if env::var_os("OCIP_CURRENT_THREAD").is_some_and(|value| value == "1") {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    runtime.enable_all().build()?.block_on(run())
}

async fn run() -> Result<(), Box<dyn Error>> {
    let usage = || {
        io::Error::other(
            "usage: ocip-server <listen-address> <tls-directory> [--clamd-socket <unix-socket> [--clamd-file-descriptor]]",
        )
    };
    let mut args = env::args_os().skip(1);
    let address = args.next().and_then(|arg| arg.into_string().ok());
    let directory = args.next().map(PathBuf::from);
    let (Some(address), Some(directory)) = (address, directory) else {
        return Err(usage().into());
    };
    let socket = match args.next() {
        None => None,
        Some(flag) if flag == "--clamd-socket" => {
            Some(PathBuf::from(args.next().ok_or_else(usage)?))
        }
        Some(_) => return Err(usage().into()),
    };
    let file_descriptor = match args.next() {
        None => false,
        Some(flag) if flag == "--clamd-file-descriptor" && socket.is_some() => true,
        Some(_) => return Err(usage().into()),
    };
    if args.next().is_some() || (file_descriptor && !cfg!(target_os = "linux")) {
        return Err(usage().into());
    }

    let identity = Identity::from_pem(
        fs::read(directory.join("server.pem"))?,
        fs::read(directory.join("server.key"))?,
    );
    let ca = Certificate::from_pem(fs::read(directory.join("ca.pem"))?);
    let service = match socket {
        #[cfg(target_os = "linux")]
        Some(socket) if file_descriptor => InspectionService::with_clamd_file_descriptor(socket),
        Some(socket) => InspectionService::with_clamd_socket(socket),
        None => InspectionService::local_demo(),
    }
    .map_err(|_| io::Error::other("invalid local policy registry"))?;
    let listener = TcpListener::bind(address).await?;
    eprintln!("OCIP listening on {}", listener.local_addr()?);

    service
        .serve(listener, identity, ca, async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("shutdown signal unavailable: {error}");
            }
        })
        .await?;
    Ok(())
}
