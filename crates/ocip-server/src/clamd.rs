//! A single ClamAV scan over a local socket.

use std::{env, io, path::Path, sync::OnceLock, time::Duration};

use ocip_proto::v1alpha1::ErrorReason;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    time::{Instant, timeout_at},
};

#[cfg(target_os = "linux")]
mod descriptor;

#[derive(Default)]
pub(super) struct RetainedScanner {
    #[cfg(target_os = "linux")]
    sessions: descriptor::FileSessions,
}

impl RetainedScanner {
    pub(super) async fn scan(
        &self,
        path: &Path,
        deadline: Instant,
        pass_file: bool,
        body: &[u8],
    ) -> Result<bool, ErrorReason> {
        #[cfg(target_os = "linux")]
        if pass_file {
            let started = profiling_enabled().then(Instant::now);
            if let Some(verdict) = io_until(deadline, self.sessions.scan(path, body)).await? {
                if let Some(started) = started {
                    eprintln!(
                        "OCIP_PROFILE clamd bytes={} chunks=1 total_us={} transport=fildes_session",
                        body.len(),
                        started.elapsed().as_micros()
                    );
                }
                return Ok(verdict);
            }
        }
        let mut scanner = Scan::open(path, deadline, false).await?;
        #[cfg(not(target_os = "linux"))]
        let _ = pass_file;
        scanner.push(body).await?;
        scanner.finish().await
    }
}

const MAX_RESPONSE: u64 = 4096;
pub(super) fn profiling_enabled() -> bool {
    static PROFILE: OnceLock<bool> = OnceLock::new();
    *PROFILE.get_or_init(|| env::var_os("OCIP_PROFILE").is_some())
}

#[derive(Default)]
struct ScanProfile {
    bytes: usize,
    chunks: usize,
    push: Duration,
}

pub(super) struct Scan {
    socket: UnixStream,
    deadline: Instant,
    profile: Option<ScanProfile>,
    #[cfg(target_os = "linux")]
    file: Option<descriptor::StagedFile>,
}

impl Scan {
    pub(super) async fn open(
        path: &Path,
        deadline: Instant,
        pass_file: bool,
    ) -> Result<Self, ErrorReason> {
        let socket = io_until(deadline, UnixStream::connect(path)).await?;
        let profile = profiling_enabled().then(ScanProfile::default);
        #[cfg(not(target_os = "linux"))]
        let _ = pass_file;
        let mut scan = Self {
            socket,
            deadline,
            profile,
            #[cfg(target_os = "linux")]
            file: pass_file.then(descriptor::StagedFile::try_open).flatten(),
        };
        if !scan.passes_file() {
            io_until(deadline, scan.socket.write_all(b"zINSTREAM\0")).await?;
        }
        Ok(scan)
    }

    pub(super) async fn push(&mut self, bytes: &[u8]) -> Result<(), ErrorReason> {
        if bytes.is_empty() {
            return Ok(());
        }
        let len = u32::try_from(bytes.len()).map_err(|_| ErrorReason::InternalProcessing)?;
        let header = len.to_be_bytes();
        let started = self.profile.as_ref().map(|_| Instant::now());
        #[cfg(target_os = "linux")]
        let result = if let Some(file) = &mut self.file {
            file.push(bytes).map_err(|_| ErrorReason::EngineUnavailable)
        } else {
            self.push_stream(&header, bytes).await
        };
        #[cfg(not(target_os = "linux"))]
        let result = self.push_stream(&header, bytes).await;
        if let (Some(profile), Some(started)) = (&mut self.profile, started) {
            profile.bytes += bytes.len();
            profile.chunks += 1;
            profile.push += started.elapsed();
        }
        result
    }

    async fn push_stream(&mut self, header: &[u8], bytes: &[u8]) -> Result<(), ErrorReason> {
        io_until(self.deadline, async {
            let mut parts = [io::IoSlice::new(header), io::IoSlice::new(bytes)];
            let mut pending = parts.as_mut_slice();
            while !pending.is_empty() {
                let written = self.socket.write_vectored(pending).await?;
                if written == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                io::IoSlice::advance_slices(&mut pending, written);
            }
            Ok(())
        })
        .await
    }

    fn passes_file(&self) -> bool {
        #[cfg(target_os = "linux")]
        return self.file.is_some();
        #[cfg(not(target_os = "linux"))]
        false
    }

    /// The scanner must explicitly return OK or FOUND. All other
    /// responses, including scan-limit and truncated replies, fail closed.
    pub(super) async fn finish(mut self) -> Result<bool, ErrorReason> {
        let started = self.profile.as_ref().map(|_| Instant::now());
        let passes_file = self.passes_file();
        #[cfg(target_os = "linux")]
        if let Some(file) = &mut self.file {
            io_until(self.deadline, file.send(&mut self.socket)).await?;
        }
        if !passes_file {
            io_until(self.deadline, self.socket.write_all(&[0; 4])).await?;
        }
        let mut response = Vec::new();
        let mut reader = BufReader::new(self.socket).take(MAX_RESPONSE);
        io_until(self.deadline, reader.read_until(0, &mut response)).await?;
        if let (Some(profile), Some(started)) = (self.profile, started) {
            eprintln!(
                "OCIP_PROFILE clamd bytes={} chunks={} push_us={} verdict_us={} transport={}",
                profile.bytes,
                profile.chunks,
                profile.push.as_micros(),
                started.elapsed().as_micros(),
                if passes_file { "fildes" } else { "instream" }
            );
        }
        scan_result(&response, passes_file)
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

fn scan_result(response: &[u8], passes_file: bool) -> Result<bool, ErrorReason> {
    let verdict = if passes_file {
        response.strip_prefix(b"fd[").and_then(|response| {
            let end = response.iter().position(|byte| *byte == b']')?;
            if end == 0 || !response[..end].iter().all(u8::is_ascii_digit) {
                return None;
            }
            response[end..].strip_prefix(b"]: ")
        })
    } else {
        response.strip_prefix(b"stream: ")
    };
    if verdict == Some(b"OK\0") {
        return Ok(false);
    }
    let detected = verdict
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
    fn descriptor_verdicts_require_a_complete_reply_for_a_descriptor() {
        assert_eq!(scan_result(b"fd[11]: OK\0", true), Ok(false));
        assert_eq!(scan_result(b"fd[11]: Test FOUND\0", true), Ok(true));
        for reply in [b"fd[11]: OK".as_slice(), b"fd[x]: OK\0", b"stream: OK\0"] {
            assert_eq!(
                scan_result(reply, true),
                Err(ErrorReason::EngineUnavailable)
            );
        }
    }

    #[test]
    fn only_explicit_complete_verdicts_are_accepted() {
        assert_eq!(scan_result(b"stream: OK\0", false), Ok(false));
        assert_eq!(
            scan_result(b"stream: OCIP.Pilot.UNOFFICIAL FOUND\0", false),
            Ok(true)
        );
        for reply in [
            b"stream: OK".as_slice(),
            b"INSTREAM size limit exceeded. ERROR\0",
            b"stream: FOUND\0",
            b"stream: OK\0stream: Something FOUND\0",
        ] {
            assert_eq!(
                scan_result(reply, false),
                Err(ErrorReason::EngineUnavailable)
            );
        }
    }
}
