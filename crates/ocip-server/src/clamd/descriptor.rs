use std::{
    fs::File,
    io::{self, IoSlice, Seek, Write},
    mem::MaybeUninit,
    os::{fd::AsFd, unix::fs::FileExt},
    path::Path,
    sync::Mutex,
    time::Duration,
};

use rustix::{
    fs::{MemfdFlags, memfd_create},
    net::{SendAncillaryBuffer, SendAncillaryMessage, SendFlags, sendmsg},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Interest},
    net::UnixStream,
    sync::{Semaphore, SemaphorePermit},
    time::Instant,
};

// Each retained stream is independently capped at 16 MiB by OCIP. Holding
// the permit through the scan bounds concurrent staging to 256 MiB.
static STAGING: Semaphore = Semaphore::const_new(16);
// Unary files are independently limited to 256 KiB and may be kept idle.
static RETAINED_STAGING: Semaphore = Semaphore::const_new(16);

pub(super) struct StagedFile {
    file: File,
    _permit: SemaphorePermit<'static>,
}

impl StagedFile {
    pub(super) fn try_open() -> Option<Self> {
        Self::try_open_in(&STAGING)
    }

    fn try_open_in(staging: &'static Semaphore) -> Option<Self> {
        let permit = staging.try_acquire().ok()?;
        let file = memfd_create(c"ocip-clamav", MemfdFlags::CLOEXEC).ok()?;
        Some(Self {
            file: file.into(),
            _permit: permit,
        })
    }

    pub(super) fn push(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.file.write_all(bytes)
    }

    pub(super) async fn send(&mut self, socket: &mut UnixStream) -> io::Result<()> {
        self.file.rewind()?;
        const COMMAND: &[u8] = b"zFILDES\0\0";
        let sent = loop {
            socket.writable().await?;
            match socket.try_io(Interest::WRITABLE, || self.send_fd(socket, COMMAND)) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                result => break result?,
            }
        };
        socket.write_all(&COMMAND[sent..]).await
    }

    fn send_fd(&self, socket: &UnixStream, command: &[u8]) -> io::Result<usize> {
        let mut control = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
        let mut message = SendAncillaryBuffer::new(&mut control);
        let descriptors = [self.file.as_fd()];
        assert!(message.push(SendAncillaryMessage::ScmRights(&descriptors)));
        // SCM_RIGHTS on a UNIX stream requires at least one ordinary byte.
        let count = sendmsg(
            socket,
            &[IoSlice::new(command)],
            &mut message,
            SendFlags::NOSIGNAL,
        )?;
        if count == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        Ok(count)
    }
}

// Each connection has at most one scan outstanding. Keep only a bounded
// number of short-lived idle connections and validate the reply ID.
#[derive(Default)]
pub(in crate::clamd) struct FileSessions {
    idle: Mutex<Vec<Session>>,
}

struct Session {
    socket: BufReader<UnixStream>,
    request_id: u32,
    file: StagedFile,
    file_len: usize,
    reply: Vec<u8>,
    idle_since: Instant,
}

impl FileSessions {
    pub(in crate::clamd) async fn scan(
        &self,
        path: &Path,
        body: &[u8],
    ) -> io::Result<Option<bool>> {
        let existing = {
            let mut idle = self.idle.lock().expect("ClamAV connection pool");
            idle.retain(|session| session.idle_since.elapsed() < Duration::from_secs(1));
            idle.pop()
        };
        let mut session = match existing {
            Some(session)
                if session
                    .socket
                    .get_ref()
                    .try_read(&mut [0])
                    .is_err_and(|error| error.kind() == io::ErrorKind::WouldBlock) =>
            {
                session
            }
            _ => {
                let Some(file) = StagedFile::try_open_in(&RETAINED_STAGING) else {
                    return Ok(None);
                };
                let mut socket = UnixStream::connect(path).await?;
                socket.write_all(b"zIDSESSION\0").await?;
                Session {
                    socket: BufReader::with_capacity(256, socket),
                    request_id: 1,
                    file,
                    file_len: 0,
                    reply: Vec::with_capacity(128),
                    idle_since: Instant::now(),
                }
            }
        };
        // The previous request's terminal reply was verified before reuse.
        // Replace the entire file, removing any suffix of a larger request.
        session.file.file.write_all_at(body, 0)?;
        if session.file_len > body.len() {
            session.file.file.set_len(body.len() as u64)?;
        }
        session.file_len = body.len();
        session.file.send(session.socket.get_mut()).await?;
        session.reply.clear();
        (&mut session.socket)
            .take(super::MAX_RESPONSE)
            .read_until(0, &mut session.reply)
            .await?;
        let reply = &session.reply;
        let body_offset = reply
            .iter()
            .position(|byte| *byte == b':')
            .filter(|end| reply.get(end + 1) == Some(&b' '))
            .filter(|end| {
                std::str::from_utf8(&reply[..*end])
                    .ok()
                    .and_then(|id| id.parse::<u32>().ok())
                    == Some(session.request_id)
            })
            .map(|end| end + 2)
            .ok_or(io::ErrorKind::InvalidData)?;
        let verdict = super::scan_result(&reply[body_offset..], true)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        if session.request_id < 1024 && session.socket.buffer().is_empty() {
            session.request_id += 1;
            session.idle_since = Instant::now();
            let mut idle = self.idle.lock().expect("ClamAV connection pool");
            if idle.len() < 16 {
                idle.push(session);
            }
        }
        Ok(Some(verdict))
    }
}
