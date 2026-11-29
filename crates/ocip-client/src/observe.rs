use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

use ocip_proto::v1alpha1::Action;
use tokio::{sync::mpsc, task::JoinHandle};

use crate::{Client, ClientError, Direction, MAX_BODY_BYTES, ProcessingMode};

const QUEUE_DEPTH: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObservationDecision {
    Allow,
    Block,
    Modify,
}

impl ObservationDecision {
    pub(super) fn from_wire(action: i32) -> Option<Self> {
        match Action::try_from(action).ok()? {
            Action::Allow => Some(Self::Allow),
            Action::Block => Some(Self::Block),
            Action::Modify => Some(Self::Modify),
            Action::Unspecified | Action::Error => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Observation {
    pub decision: ObservationDecision,
    pub audit_id: [u8; 16],
}

impl Client {
    /// Returns the policy's hypothetical decision for a UTF-8 plain-text sample.
    pub async fn observe(
        &mut self,
        body: &[u8],
        policy_ref: &str,
        direction: Direction,
    ) -> Result<Observation, ClientError> {
        let report = self
            .inspect_report(
                body,
                "text/plain",
                policy_ref,
                direction,
                ProcessingMode::Observe,
            )
            .await?;
        Ok(Observation {
            decision: report.observation.ok_or(ClientError::Protocol)?,
            audit_id: report.audit_id,
        })
    }

    /// Starts a worker on the current Tokio runtime with room for 16 queued
    /// samples and one in-flight RPC. Forwarding can use `Observer::try_sample`
    /// without waiting for the observation result.
    pub fn start_observer(&self, policy_ref: impl Into<String>) -> Observer {
        let policy: Arc<str> = policy_ref.into().into();
        self.start_observer_with_policies(Arc::clone(&policy), policy)
    }

    /// Starts one worker that selects the configured policy by sample direction.
    pub fn start_directional_observer(
        &self,
        request_policy: impl Into<String>,
        response_policy: impl Into<String>,
    ) -> Observer {
        self.start_observer_with_policies(
            request_policy.into().into(),
            response_policy.into().into(),
        )
    }

    fn start_observer_with_policies(
        &self,
        request_policy: Arc<str>,
        response_policy: Arc<str>,
    ) -> Observer {
        let client = self.clone();
        Observer::spawn(QUEUE_DEPTH, move |sample| {
            let mut client = client.clone();
            let policy = Arc::clone(match sample.direction {
                Direction::Request => &request_policy,
                Direction::Response => &response_policy,
                Direction::Unspecified => unreachable!("samples have a direction"),
            });
            async move {
                client
                    .observe(&sample.body, &policy, sample.direction)
                    .await
            }
        })
    }
}

struct Sample {
    body: Vec<u8>,
    direction: Direction,
}

#[derive(Default)]
struct Counters {
    dropped: AtomicU64,
    failed: AtomicU64,
    allowed: AtomicU64,
    blocked: AtomicU64,
    modified: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ObservationStats {
    pub dropped: u64,
    pub failed: u64,
    pub would_allow: u64,
    pub would_block: u64,
    pub would_modify: u64,
}

pub struct Observer {
    sender: mpsc::Sender<Sample>,
    counters: Arc<Counters>,
    worker: JoinHandle<()>,
}

impl Observer {
    fn spawn<F, Fut>(capacity: usize, mut observe_one: F) -> Self
    where
        F: FnMut(Sample) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Observation, ClientError>> + Send,
    {
        let (sender, mut receiver) = mpsc::channel(capacity);
        let counters = Arc::new(Counters::default());
        let worker_counters = Arc::clone(&counters);
        let worker = tokio::spawn(async move {
            while let Some(sample) = receiver.recv().await {
                let counter = match observe_one(sample).await {
                    Ok(outcome) => match outcome.decision {
                        ObservationDecision::Allow => &worker_counters.allowed,
                        ObservationDecision::Block => &worker_counters.blocked,
                        ObservationDecision::Modify => &worker_counters.modified,
                    },
                    Err(_) => &worker_counters.failed,
                };
                counter.fetch_add(1, Relaxed);
            }
        });
        Self {
            sender,
            counters,
            worker,
        }
    }

    /// Copies an eligible sample only when a queue slot is available. A false
    /// result records a dropped observation and has no forwarding effect.
    pub fn try_sample(&self, body: &[u8], direction: Direction) -> bool {
        if body.len() <= MAX_BODY_BYTES
            && direction != Direction::Unspecified
            && let Ok(slot) = self.sender.try_reserve()
        {
            slot.send(Sample {
                body: body.to_vec(),
                direction,
            });
            return true;
        }
        self.counters.dropped.fetch_add(1, Relaxed);
        false
    }

    pub fn stats(&self) -> ObservationStats {
        ObservationStats {
            dropped: self.counters.dropped.load(Relaxed),
            failed: self.counters.failed.load(Relaxed),
            would_allow: self.counters.allowed.load(Relaxed),
            would_block: self.counters.blocked.load(Relaxed),
            would_modify: self.counters.modified.load(Relaxed),
        }
    }
}

impl Drop for Observer {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::{Notify, Semaphore};

    use super::*;
    use crate::ErrorReason;

    #[tokio::test]
    async fn full_queue_drops_samples_while_the_detector_is_stalled() {
        let started = Arc::new(Notify::new());
        let release = Arc::new(Semaphore::new(0));
        let observer = Observer::spawn(1, {
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            move |sample| {
                let started = Arc::clone(&started);
                let release = Arc::clone(&release);
                async move {
                    assert_eq!(sample.direction, Direction::Request);
                    started.notify_one();
                    release.acquire().await.unwrap().forget();
                    Ok(Observation {
                        decision: ObservationDecision::Block,
                        audit_id: [1; 16],
                    })
                }
            }
        });

        assert!(observer.try_sample(b"in flight", Direction::Request));
        tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .unwrap();
        assert!(observer.try_sample(b"queued", Direction::Request));
        assert!(!observer.try_sample(b"queue full", Direction::Request));
        assert!(!observer.try_sample(&[0; MAX_BODY_BYTES + 1], Direction::Response));
        assert_eq!(
            observer.stats(),
            ObservationStats {
                dropped: 2,
                ..Default::default()
            }
        );
        release.add_permits(2);
        wait_for_stats(&observer, |stats| stats.would_block == 2).await;
        assert_eq!(observer.stats().dropped, 2);
    }

    #[tokio::test]
    async fn a_failed_observation_does_not_stop_later_samples() {
        let observer = Observer::spawn(2, |sample| async move {
            match sample.body.as_slice() {
                b"failed" => Err(ClientError::Inspection(ErrorReason::EngineTimeout)),
                b"next" => Ok(Observation {
                    decision: ObservationDecision::Modify,
                    audit_id: [2; 16],
                }),
                _ => panic!("unexpected sample"),
            }
        });
        assert!(observer.try_sample(b"failed", Direction::Request));
        assert!(observer.try_sample(b"next", Direction::Response));
        wait_for_stats(&observer, |stats| stats.would_modify == 1).await;
        assert_eq!(
            observer.stats(),
            ObservationStats {
                failed: 1,
                would_modify: 1,
                ..Default::default()
            }
        );
    }

    async fn wait_for_stats(observer: &Observer, matches: impl Fn(ObservationStats) -> bool) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while !matches(observer.stats()) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
