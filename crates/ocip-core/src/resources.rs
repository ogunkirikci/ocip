//! Resource accounting shared by buffered session owners.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ByteLimits {
    pub metadata_bytes: u64,
    pub chunk_bytes: u64,
    pub input_bytes: u64,
    pub output_bytes: u64,
}

impl ByteLimits {
    pub(crate) const UNBOUNDED: Self = Self {
        metadata_bytes: u64::MAX,
        chunk_bytes: u64::MAX,
        input_bytes: u64::MAX,
        output_bytes: u64::MAX,
    };

    /// Checks the aggregate bytes of client-controlled startup fields.
    pub fn allows_metadata(self, lengths: impl IntoIterator<Item = u64>) -> bool {
        lengths
            .into_iter()
            .try_fold(0_u64, u64::checked_add)
            .is_some_and(|bytes| bytes <= self.metadata_bytes)
    }

    /// Check a transformed body size before allocating or extending its buffer.
    pub fn allows_output(self, bytes: u64) -> bool {
        bytes <= self.output_bytes
    }
}

/// A bounded application queue. The transport owns a chunk once it is popped.
pub struct OutputQueue {
    chunks: VecDeque<Vec<u8>>,
    bytes: usize,
    max_chunks: usize,
    max_bytes: usize,
}

impl OutputQueue {
    pub fn new(max_chunks: usize, max_bytes: usize) -> Self {
        Self {
            chunks: VecDeque::new(),
            bytes: 0,
            max_chunks,
            max_bytes,
        }
    }

    pub fn can_push(&self, len: usize) -> bool {
        self.chunks.len() < self.max_chunks && len <= self.max_bytes - self.bytes
    }

    /// Returns the original chunk if the owning task must wait for capacity.
    pub fn try_push(&mut self, chunk: Vec<u8>) -> Result<(), Vec<u8>> {
        if !self.can_push(chunk.len()) {
            return Err(chunk);
        }

        self.bytes += chunk.len();
        self.chunks.push_back(chunk);
        Ok(())
    }

    pub fn pop(&mut self) -> Option<Vec<u8>> {
        let chunk = self.chunks.pop_front()?;
        self.bytes -= chunk.len();
        Some(chunk)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeadlineError {
    Total,
    Idle,
}

/// A monotonic-clock budget. The owner supplies the observation time for each event.
#[derive(Debug)]
pub struct SessionClock {
    total_deadline: Instant,
    idle_timeout: Duration,
    last_progress: Option<Instant>,
}

impl SessionClock {
    /// Returns None if the configured total deadline cannot be represented.
    pub fn new(
        start: Instant,
        total_timeout: Duration,
        idle_timeout: Duration,
        caller_deadline: Option<Instant>,
    ) -> Option<Self> {
        let server_deadline = start.checked_add(total_timeout)?;
        Some(Self {
            total_deadline: caller_deadline
                .map_or(server_deadline, |caller| caller.min(server_deadline)),
            idle_timeout,
            last_progress: Some(start),
        })
    }

    pub fn next_deadline(&self) -> (Instant, DeadlineError) {
        if let Some(idle_deadline) = self
            .last_progress
            .and_then(|last| last.checked_add(self.idle_timeout))
            && idle_deadline < self.total_deadline
        {
            return (idle_deadline, DeadlineError::Idle);
        }
        (self.total_deadline, DeadlineError::Total)
    }

    pub fn check(&self, now: Instant) -> Result<(), DeadlineError> {
        let (deadline, reason) = self.next_deadline();
        if now >= deadline {
            return Err(reason);
        }
        Ok(())
    }

    /// Marks valid I/O progress, or resumes idle tracking after inspection.
    pub fn progress(&mut self, now: Instant) -> Result<(), DeadlineError> {
        self.check(now)?;
        self.last_progress = Some(now);
        Ok(())
    }

    /// Detector work uses its own budget and retains the session's total deadline.
    pub fn enter_processing(&mut self, now: Instant) -> Result<(), DeadlineError> {
        self.check(now)?;
        self.last_progress = None;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdmissionLimits {
    pub global_sessions: usize,
    pub sessions_per_tenant: usize,
    pub workers: usize,
    pub worker_timeout: Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionError {
    Closed,
    TenantQuota,
    GlobalQuota,
    WorkersBusy,
}

#[derive(Debug, Default)]
struct Usage {
    closed: bool,
    sessions: usize,
    workers: usize,
    tenants: HashMap<Arc<str>, usize>,
}

#[derive(Debug)]
struct AdmissionState {
    limits: AdmissionLimits,
    usage: Mutex<Usage>,
}

impl AdmissionState {
    fn usage(&self) -> MutexGuard<'_, Usage> {
        self.usage.lock().expect("admission mutex poisoned")
    }
}

/// Coordinates tenant and global capacity reservations under a single lock.
#[derive(Clone, Debug)]
pub struct Admission(Arc<AdmissionState>);

impl Admission {
    pub fn new(limits: AdmissionLimits) -> Self {
        Self(Arc::new(AdmissionState {
            limits,
            usage: Mutex::new(Usage::default()),
        }))
    }

    /// Call only after validating the startup message and authorizing the tenant.
    pub fn try_open(&self, tenant: &str) -> Result<SessionPermit, AdmissionError> {
        let mut usage = self.0.usage();
        if usage.closed {
            return Err(AdmissionError::Closed);
        }
        if usage.tenants.get(tenant).copied().unwrap_or(0) >= self.0.limits.sessions_per_tenant {
            return Err(AdmissionError::TenantQuota);
        }
        if usage.sessions >= self.0.limits.global_sessions {
            return Err(AdmissionError::GlobalQuota);
        }

        let tenant: Arc<str> = Arc::from(tenant);
        *usage.tenants.entry(Arc::clone(&tenant)).or_default() += 1;
        usage.sessions += 1;
        Ok(SessionPermit {
            admission: Arc::clone(&self.0),
            tenant,
            cancelled: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Existing sessions may finish, including detector work started during draining.
    pub fn close(&self) {
        self.0.usage().closed = true;
    }

    pub fn is_drained(&self) -> bool {
        let usage = self.0.usage();
        usage.closed && usage.sessions == 0 && usage.workers == 0
    }
}

/// Drop on completion, disconnect or cancellation.
#[must_use = "keep the permit alive until the session ends"]
#[derive(Debug)]
pub struct SessionPermit {
    admission: Arc<AdmissionState>,
    tenant: Arc<str>,
    cancelled: Arc<AtomicBool>,
}

impl SessionPermit {
    /// Reserves a worker immediately without queueing. The worker owns the permit.
    pub fn try_start_worker(&self, start: Instant) -> Result<WorkerPermit, AdmissionError> {
        let mut usage = self.admission.usage();
        if usage.workers >= self.admission.limits.workers {
            return Err(AdmissionError::WorkersBusy);
        }

        usage.workers += 1;
        Ok(WorkerPermit {
            admission: Arc::clone(&self.admission),
            cancelled: Arc::clone(&self.cancelled),
            start,
        })
    }
}

impl Drop for SessionPermit {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        let mut usage = self.admission.usage();
        usage.sessions -= 1;
        let count = usage
            .tenants
            .get_mut(&self.tenant)
            .expect("open session lacks a tenant reservation");
        *count -= 1;
        if *count == 0 {
            usage.tenants.remove(&self.tenant);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerStop {
    Cancelled,
    Timeout,
}

/// A detector checks this permit cooperatively and drops it only after work ends.
#[must_use = "move the permit into the detector job"]
#[derive(Debug)]
pub struct WorkerPermit {
    admission: Arc<AdmissionState>,
    cancelled: Arc<AtomicBool>,
    start: Instant,
}

impl WorkerPermit {
    pub fn check(&self, now: Instant) -> Result<(), WorkerStop> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(WorkerStop::Cancelled);
        }
        if now.saturating_duration_since(self.start) >= self.admission.limits.worker_timeout {
            return Err(WorkerStop::Timeout);
        }
        Ok(())
    }
}

impl Drop for WorkerPermit {
    fn drop(&mut self) {
        self.admission.usage().workers -= 1;
    }
}
