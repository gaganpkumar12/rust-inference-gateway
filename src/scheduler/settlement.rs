//! Bounded overlap of completed provider calls with durable settlement.
use super::{Inner, QueueError, Scheduler};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::sync::oneshot;

struct Settlement(Arc<Inner>);

impl Settlement {
    fn claim(inner: &Arc<Inner>) -> Option<Self> {
        let mut queues = inner.queues.lock().expect("scheduler mutex");
        // Only weighted scheduling opts in. A slow ledger must apply
        // backpressure, so allow at most one tail per four workers.
        let limit = queues.weighted_workers?.div_ceil(4);
        if queues.settling >= limit {
            return None;
        }
        queues.settling += 1;
        queues.all_jobs += 1;
        Some(Self(inner.clone()))
    }
}

impl Drop for Settlement {
    fn drop(&mut self) {
        let mut queues = self.0.queues.lock().expect("scheduler mutex");
        queues.settling -= 1;
        queues.all_jobs -= 1;
        if queues.all_jobs == 0 {
            self.0.drained.notify_waiters();
        }
    }
}

impl Scheduler {
    /// The worker owns the future even if the client disconnects. After
    /// observed completion we may transfer that ownership to a tracked task.
    /// The caller always awaits the original future's result.
    pub(crate) async fn run_inference<T, F>(
        &self,
        tenant: &str,
        wait: Duration,
        start: impl FnOnce(oneshot::Sender<()>) -> F + Send + 'static,
    ) -> Result<T, QueueError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let inner = self.inner.clone();
        let (send, reply) = oneshot::channel();
        self.run(tenant, wait, async move {
            let (done, observed) = oneshot::channel();
            let mut job = Box::pin(start(done));
            tokio::select! {
                result = &mut job => { let _ = send.send(result); }
                Ok(()) = observed => {
                    if let Some(guard) = Settlement::claim(&inner) {
                        tokio::spawn(async move {
                            let _guard = guard;
                            let _ = send.send(job.await);
                        });
                    } else {
                        let _ = send.send(job.await);
                    }
                }
            }
        })
        .await?;
        reply.await.map_err(|_| QueueError::Closed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::TenantCapacity;
    use tokio::time::timeout;

    const WAIT: Duration = Duration::from_secs(2);

    fn scheduler() -> Scheduler {
        let capacity = [("a", 1), ("b", 1), ("pro", 2)].map(|(name, weight)| TenantCapacity {
            tenant: name.into(),
            weight,
            max_active: usize::from(weight),
            queue_limit: 4,
            reserved: false,
            rate_per_second: 100,
            rate_burst: 100,
        });
        Scheduler::weighted_elastic(Vec::from(capacity), 4, 12, false).unwrap()
    }

    #[tokio::test]
    async fn completed_provider_releases_worker_but_drain_tracks_disconnected_settlement() {
        let s = scheduler();
        let (ready, observed) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let (settled, recorded) = oneshot::channel();
        let worker = s.clone();
        let caller = tokio::spawn(async move {
            worker
                .run_inference("a", WAIT, move |done| async move {
                    done.send(()).unwrap();
                    ready.send(()).unwrap();
                    wait.await.unwrap();
                    settled.send(()).unwrap();
                })
                .await
        });
        timeout(WAIT, observed).await.unwrap().unwrap();
        // Tenant a has max_active=1.
        assert_eq!(s.run("a", WAIT, async { 17 }).await, Ok(17));
        assert!(!caller.is_finished());
        caller.abort();
        assert!(timeout(Duration::from_millis(20), s.drain()).await.is_err());
        release.send(()).unwrap();
        timeout(WAIT, s.drain()).await.unwrap();
        recorded.await.unwrap();
    }

    #[tokio::test]
    async fn full_settlement_pool_and_missing_signal_keep_execution_slot() {
        for terminal in [true, false] {
            let s = scheduler();
            let guard = terminal.then(|| Settlement::claim(&s.inner).unwrap());
            let worker = s.clone();
            let (ready, observed) = oneshot::channel();
            let (release, wait) = oneshot::channel();
            let caller = tokio::spawn(async move {
                worker
                    .run_inference("a", WAIT, move |done| async move {
                        if terminal {
                            done.send(()).unwrap();
                        } else {
                            drop(done);
                        }
                        ready.send(()).unwrap();
                        wait.await.unwrap();
                        42
                    })
                    .await
            });
            timeout(WAIT, observed).await.unwrap().unwrap();
            assert_eq!(
                s.run("a", Duration::from_millis(25), async {}).await,
                Err(QueueError::Expired)
            );
            release.send(()).unwrap();
            assert_eq!(caller.await.unwrap(), Ok(42));
            drop(guard);
            timeout(WAIT, s.drain()).await.unwrap();
        }
    }
}
