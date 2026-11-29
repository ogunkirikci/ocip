//! A single ClamAV INSTREAM scan over a local socket.

use std::{io, path::Path};

use ocip_proto::v1alpha1::ErrorReason;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    time::{Instant, timeout_at},
};

const MAX_RESPONSE: u64 = 4096;

pub(super) struct Scan {
    socket: UnixStream,
    deadline: Instant,
}

impl Scan {
    pub(super) async fn open(path: &Path, deadline: Instant) -> Result<Self, ErrorReason> {
        let socket = io_until(deadline, UnixStream::connect(path)).await?;
        let mut scan = Self { socket, deadline };
        io_until(deadline, scan.socket.write_all(b"zINSTREAM\0")).await?;
        Ok(scan)
    }

    pub(super) async fn push(&mut self, bytes: &[u8]) -> Result<(), ErrorReason> {
        if bytes.is_empty() {
            return Ok(());
        }
        let len = u32::try_from(bytes.len()).map_err(|_| ErrorReason::InternalProcessing)?;
        io_until(self.deadline, async {
            self.socket.write_all(&len.to_be_bytes()).await?;
            self.socket.write_all(bytes).await
        })
        .await
    }

    /// The scanner must explicitly return OK or FOUND. All other
    /// responses, including scan-limit and truncated replies, fail closed.
    pub(super) async fn finish(mut self) -> Result<bool, ErrorReason> {
        io_until(self.deadline, self.socket.write_all(&[0; 4])).await?;
        let mut response = Vec::new();
        let mut reader = BufReader::new(self.socket).take(MAX_RESPONSE);
        io_until(self.deadline, reader.read_until(0, &mut response)).await?;
        scan_result(&response)
    }
}

async fn io_until<T>(
    deadline: Instant,
    operation: impl Future<Output = io::Result<T>>,
) -> Result<T, ErrorReason> {
    timeout_at(deadline, operation)
        .await
        .map_err(|_| ErrorReason::EngineTimeout)?
        .map_err(|_| ErrorReason::EngineUnavailable)
}

fn scan_result(response: &[u8]) -> Result<bool, ErrorReason> {
    if response == b"stream: OK\0" {
        return Ok(false);
    }
    let detected = response
        .strip_prefix(b"stream: ")
        .and_then(|value| value.strip_suffix(b" FOUND\0"))
        .is_some_and(|name| !name.is_empty() && name.iter().all(u8::is_ascii_graphic));
    if detected {
        return Ok(true);
    }
    Err(ErrorReason::EngineUnavailable)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_explicit_complete_verdicts_are_accepted() {
        assert_eq!(scan_result(b"stream: OK\0"), Ok(false));
        assert_eq!(
            scan_result(b"stream: OCIP.Pilot.UNOFFICIAL FOUND\0"),
            Ok(true)
        );
        for reply in [
            b"stream: OK".as_slice(),
            b"INSTREAM size limit exceeded. ERROR\0",
            b"stream: FOUND\0",
            b"stream: OK\0stream: Something FOUND\0",
        ] {
            assert_eq!(scan_result(reply), Err(ErrorReason::EngineUnavailable));
        }
    }
}
