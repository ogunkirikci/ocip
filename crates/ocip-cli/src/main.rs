use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::{env, fs};

use ocip_client::{Client, Direction, MAX_BUFFERED_BODY_BYTES, Outcome};

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<u8, String> {
    let mut args = env::args().skip(1);
    let usage = "usage: ocip-cli <https-endpoint> <server-name> <tls-directory> <policy> [--content-type <media-type>] [file|-]";
    let endpoint = args.next().ok_or(usage)?;
    let server_name = args.next().ok_or(usage)?;
    let directory = PathBuf::from(args.next().ok_or(usage)?);
    let policy = args.next().ok_or(usage)?;
    let first = args.next();
    let (content_type, file) = if first.as_deref() == Some("--content-type") {
        (args.next().ok_or(usage)?, args.next())
    } else {
        ("text/plain".into(), first)
    };
    let file = file.unwrap_or_else(|| "-".into());
    if args.next().is_some() {
        return Err(usage.into());
    }
    let tls = |file: &str| fs::read(directory.join(file)).map_err(|error| error.to_string());
    let mut body = Vec::new();
    if file == "-" {
        io::stdin()
            .lock()
            .take(MAX_BUFFERED_BODY_BYTES as u64 + 1)
            .read_to_end(&mut body)
    } else {
        fs::File::open(file).and_then(|input| {
            input
                .take(MAX_BUFFERED_BODY_BYTES as u64 + 1)
                .read_to_end(&mut body)
        })
    }
    .map_err(|error| error.to_string())?;
    if body.len() > MAX_BUFFERED_BODY_BYTES {
        return Err("content exceeds the local byte limit".into());
    }

    let mut client = Client::connect(
        endpoint,
        server_name,
        tls("ca.pem")?,
        tls("client-a.pem")?,
        tls("client-a.key")?,
    )
    .await
    .map_err(|error| format!("OCIP connection failed: {error:?}"))?;
    let outcome = tokio::select! {
        result = client.inspect_content(&body, &content_type, &policy, Direction::Request) => {
            result.map_err(|error| format!("OCIP inspection failed: {error:?}"))?
        }
        signal = tokio::signal::ctrl_c() => {
            signal.map_err(|error| error.to_string())?;
            return Err("OCIP inspection cancelled".into());
        }
    };
    let output = match &outcome {
        Outcome::Allow => &body,
        Outcome::Modify(transformed) => transformed,
        Outcome::Block => return Ok(3),
    };
    io::stdout()
        .lock()
        .write_all(output)
        .map_err(|error| error.to_string())?;
    Ok(0)
}
