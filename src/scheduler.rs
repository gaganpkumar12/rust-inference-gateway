mod admission;
mod elastic;
mod monitor;
mod settlement;
mod weighted;

use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{Notify, oneshot};

type Work = Pin<Box<dyn Future<Output = ()> + Send>>;

struct Job {
    id: u64,
    enqueued: Instant,
    max_wait: Duration,
    started: oneshot::Sender<Result<(), QueueError>>,
    work: Work,
}

// Own the queue entry only until the worker acknowledges the start. A client
// disconnect after that point must not interrupt billing or provider work.
struct Pending<'a> {
    inner: &'a Inner,
    tenant: usize,
    id: u64,
    armed: bool,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let removed = {
            let mut queues = self.inner.queues.lock().expect("scheduler mutex");
            let removed = queues.cancel(self.tenant, self.id);
            if removed.is_some() && queues.all_jobs == 0 {
                self.inner.drained.notify_waiters();
            }
            removed
        };
        // Captured futures may execute arbitrary destructors.
        drop(removed);
    }
}

#[derive(Clone)]
pub struct Scheduler {
    inner: Arc<Inner>,
}

struct Inner {
    queues: Mutex<Queues>,
    shared_ready: Notify,
    reserved_ready: Notify,
    drained: Notify,
}

enum Policy {
    Shared,
    Predictive,
    Weighted,
}

struct Queues {
    tenants: Vec<TenantQueue>,
    indexes: HashMap<String, usize>,
    shared_ready: VecDeque<usize>,
    reserved_ready: VecDeque<usize>,
    shared_waiting: usize,
    max_waiting: usize,
    all_jobs: usize,
    settling: usize,
    next_id: u64,
    admission: Option<[admission::Pool; 2]>,
    elastic: Option<elastic::Elastic>,
    weighted_workers: Option<usize>,
    recent: VecDeque<usize>,
}

struct TenantQueue {
    monitor: Option<monitor::Monitor>,
    waiting: VecDeque<Job>,
    queue_limit: usize,
    max_active: usize,
    active: usize,
    reserved: bool,
    ready: bool,
    weight: u8,
    turns_left: u8,
    recent_starts: usize,
    rate_per_second: u64,
    burst: u128,
    tokens: u128,
    refilled: Instant,
}

pub struct TenantCapacity {
    pub tenant: String,
    pub weight: u8,
    pub queue_limit: usize,
    pub max_active: usize,
    pub reserved: bool,
    pub rate_per_second: u64,
    pub rate_burst: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub enum QueueError {
    TenantFull,
    TenantRate,
    GlobalFull,
    PredictedTimeout,
    Expired,
    Closed,
}

impl Scheduler {
    pub fn new(
        capacity: Vec<TenantCapacity>,
        shared_workers: usize,
        reserved_workers: usize,
        max_waiting: usize,
    ) -> Self {
        Self::with_admission(
            capacity,
            shared_workers,
            reserved_workers,
            max_waiting,
            true,
        )
    }

    pub fn with_admission(
        capacity: Vec<TenantCapacity>,
        shared_workers: usize,
        reserved_workers: usize,
        max_waiting: usize,
        adaptive: bool,
    ) -> Self {
        Self::build(
            capacity,
            shared_workers,
            reserved_workers,
            max_waiting,
            adaptive,
            Policy::Shared,
        )
    }

    pub fn elastic(
        capacity: Vec<TenantCapacity>,
        max_waiting: usize,
        adaptive: bool,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            capacity.len() == 2
                && capacity[0].tenant != capacity[1].tenant
                && capacity.iter().all(|t| !t.reserved
                    && t.weight == 1
                    && t.max_active == 2
                    && t.queue_limit > 0
                    && t.queue_limit < max_waiting),
            "elastic borrowing needs two equal single-weight tenants, two active slots each and queue headroom"
        );
        Ok(Self::build(
            capacity,
            2,
            0,
            max_waiting,
            adaptive,
            Policy::Predictive,
        ))
    }

    fn build(
        capacity: Vec<TenantCapacity>,
        shared_workers: usize,
        reserved_workers: usize,
        max_waiting: usize,
        adaptive: bool,
        policy: Policy,
    ) -> Self {
        let admission = adaptive.then(|| {
            let pool = |reserved, workers| {
                let weight = capacity
                    .iter()
                    .filter(|t| t.reserved == reserved)
                    .map(|t| u64::from(t.weight))
                    .sum();
                admission::Pool::new(workers, weight)
            };
            [pool(false, shared_workers), pool(true, reserved_workers)]
        });
        let mut queues = Queues {
            elastic: matches!(policy, Policy::Predictive)
                .then(|| elastic::Elastic::new(Instant::now())),
            recent: VecDeque::new(),
            weighted_workers: matches!(policy, Policy::Weighted).then_some(shared_workers),
            admission,
            tenants: vec![],
            indexes: HashMap::new(),
            shared_ready: VecDeque::new(),
            reserved_ready: VecDeque::new(),
            shared_waiting: 0,
            max_waiting,
            all_jobs: 0,
            settling: 0,
            next_id: 0,
        };
        for config in capacity {
            let index = queues.tenants.len();
            queues.indexes.insert(config.tenant, index);
            let burst = u128::from(config.rate_burst) * TOKEN_SCALE;
            queues.tenants.push(TenantQueue {
                monitor: None,
                waiting: VecDeque::new(),
                queue_limit: config.queue_limit,
                active: 0,
                max_active: config.max_active,
                reserved: config.reserved,
                ready: false,
                weight: config.weight,
                turns_left: config.weight,
                recent_starts: 0,
                rate_per_second: config.rate_per_second,
                burst,
                tokens: burst,
                refilled: Instant::now(),
            });
        }
        let inner = Arc::new(Inner {
            queues: Mutex::new(queues),
            shared_ready: Notify::new(),
            reserved_ready: Notify::new(),
            drained: Notify::new(),
        });
        for (count, reserved) in [(shared_workers, false), (reserved_workers, true)] {
            for worker in 0..count {
                tokio::spawn(Arc::clone(&inner).worker(reserved, worker));
            }
        }
        Self { inner }
    }

    pub async fn run<T: Send + 'static>(
        &self,
        tenant: &str,
        max_wait: Duration,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Result<T, QueueError> {
        let (started, mut queued) = oneshot::channel();
        let (complete, result) = oneshot::channel();
        let work = Box::pin(async move {
            let _ = complete.send(work.await);
        });
        let (reserved, mut pending) = {
            let mut queues = self.inner.queues.lock().expect("scheduler mutex");
            let index = *queues.indexes.get(tenant).ok_or(QueueError::Closed)?;
            let tenant = &mut queues.tenants[index];
            let reserved = tenant.reserved;
            if let Some(m) = &mut tenant.monitor {
                m.offer(Instant::now(), !tenant.waiting.is_empty());
            }
            if !tenant.take_token() {
                return Err(QueueError::TenantRate);
            }
            if tenant.waiting.len() >= tenant.queue_limit {
                return Err(QueueError::TenantFull);
            }
            if !reserved && queues.shared_waiting >= queues.max_waiting {
                return Err(QueueError::GlobalFull);
            }
            if let Some(pools) = &queues.admission {
                let tenant = &queues.tenants[index];
                if pools[usize::from(reserved)].predicted_miss(
                    Instant::now(),
                    max_wait,
                    tenant.active,
                    tenant.weight,
                ) {
                    tracing::debug!(index, reserved, "admission predicted queue timeout");
                    return Err(QueueError::PredictedTimeout);
                }
            }
            if !reserved {
                queues.shared_waiting += 1;
            }
            if let Some(policy) = &mut queues.elastic {
                policy.arrive(index, Instant::now(), max_wait);
            }
            let id = queues.next_id;
            queues.next_id = id.wrapping_add(1);
            queues.tenants[index].waiting.push_back(Job {
                id,
                enqueued: Instant::now(),
                max_wait,
                started,
                work,
            });
            queues.tenants[index].service_changed();
            queues.all_jobs += 1;
            queues.ready(index, false);
            tracing::debug!(id, index, "queued");
            (
                reserved,
                Pending {
                    inner: &self.inner,
                    tenant: index,
                    id,
                    armed: true,
                },
            )
        };
        self.inner.signal(reserved).notify_one();
        let admission = match tokio::time::timeout(max_wait, &mut queued).await {
            Ok(reply) => reply.map_err(|_| QueueError::Closed)?,
            Err(_) => {
                // Close first, then honor a start that raced with the timer.
                queued.close();
                queued.try_recv().map_err(|_| QueueError::Expired)?
            }
        };
        pending.armed = false;
        admission?;
        result.await.map_err(|_| QueueError::Closed)
    }

    pub async fn drain(&self) {
        loop {
            let wake = self.inner.drained.notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            if self.inner.queues.lock().expect("scheduler mutex").all_jobs == 0 {
                return;
            }
            wake.await;
        }
    }
}

const TOKEN_SCALE: u128 = 1_000_000_000;

impl TenantQueue {
    fn service_changed(&mut self) {
        if let Some(m) = &mut self.monitor {
            m.service(Instant::now(), !self.waiting.is_empty(), self.active);
        }
    }

    fn take_token(&mut self) -> bool {
        let at = Instant::now();
        let refill = at
            .duration_since(self.refilled)
            .as_nanos()
            .saturating_mul(u128::from(self.rate_per_second));
        self.tokens = self.tokens.saturating_add(refill).min(self.burst);
        self.refilled = at;
        if let Some(tokens) = self.tokens.checked_sub(TOKEN_SCALE) {
            self.tokens = tokens;
            true
        } else {
            false
        }
    }
}

impl Queues {
    fn ring(&mut self, reserved: bool) -> &mut VecDeque<usize> {
        if reserved {
            &mut self.reserved_ready
        } else {
            &mut self.shared_ready
        }
    }

    fn ready(&mut self, index: usize, front: bool) {
        let tenant = &mut self.tenants[index];
        if tenant.ready || tenant.waiting.is_empty() || tenant.active >= tenant.max_active {
            return;
        }
        tenant.ready = true;
        let reserved = tenant.reserved;
        let ring = self.ring(reserved);
        if front {
            ring.push_front(index);
        } else {
            ring.push_back(index);
        }
    }

    fn cancel(&mut self, index: usize, id: u64) -> Option<Job> {
        let tenant = &mut self.tenants[index];
        let pos = tenant.waiting.iter().position(|job| job.id == id)?;
        let job = tenant.waiting.remove(pos)?;
        tenant.service_changed();
        if let Some(m) = &mut tenant.monitor {
            m.check(Instant::now(), true);
        }
        let reserved = tenant.reserved;
        if !reserved {
            self.shared_waiting -= 1;
        }
        self.all_jobs -= 1;
        if tenant.waiting.is_empty() {
            tenant.turns_left = tenant.weight;
            if tenant.ready {
                tenant.ready = false;
                self.ring(reserved).retain(|&entry| entry != index);
            }
        }
        tracing::debug!(id, index, "removed before start");
        Some(job)
    }

    fn pop(&mut self, reserved: bool, discarded: &mut Vec<Work>) -> Option<(usize, Work)> {
        while let Some(&index) = self.ring(reserved).front() {
            if let Some(workers) = self.weighted_workers {
                let pos = self.weighted_position(workers)?;
                // Keep FIFO tie order among all other ready tenants.
                if pos != 0 {
                    let winner = self.shared_ready.remove(pos).expect("ready position");
                    self.shared_ready.push_front(winner);
                }
            } else if let Some(policy) = &self.elastic
                && self.tenants[index].active != 0
            {
                let peer = 1 - index;
                if self.tenants[peer].ready {
                    // Both ready, but only the peer is below its one-slot share.
                    self.shared_ready.swap(0, 1);
                } else if !policy.can_lend(peer, Instant::now()) {
                    // Stay ready. The owner's completion or next enqueue wakes us.
                    return None;
                }
            }
            let index = self.ring(reserved).pop_front().expect("ready tenant");
            let tenant = &mut self.tenants[index];
            tenant.ready = false;
            // A turn buys a live start. Skip expired heads without rotating
            // this tenant behind its peers or occupying a worker slot.
            while let Some(job) = tenant.waiting.pop_front() {
                if !reserved {
                    self.shared_waiting -= 1;
                }
                let waited = job.enqueued.elapsed();
                let expired = waited >= job.max_wait;
                let admission = if expired {
                    Err(QueueError::Expired)
                } else {
                    Ok(())
                };
                if job.started.send(admission).is_err() || expired {
                    if let Some(m) = &mut tenant.monitor {
                        m.check(Instant::now(), true);
                    }
                    tracing::debug!(id = job.id, index, expired, "skipped before start");
                    self.all_jobs -= 1;
                    tenant.service_changed();
                    discarded.push(job.work);
                    continue;
                }
                tracing::debug!(
                    id = job.id,
                    index,
                    wait_us = waited.as_micros() as u64,
                    "started"
                );
                if self.elastic.is_some() && tenant.active == 1 {
                    tracing::debug!(target: "capacity", id=job.id, index, "borrowed worker");
                }
                tracing::debug!(target: "tiers", id=job.id, index, active=tenant.active,
                    recent=tenant.recent_starts, peers=?self.shared_ready, "start");
                if let Some(m) = &mut tenant.monitor {
                    let borrowed = (self.elastic.is_some() || self.weighted_workers.is_some())
                        && tenant.active >= usize::from(tenant.weight);
                    m.start(Instant::now(), !tenant.waiting.is_empty(), borrowed);
                }
                tenant.active += 1;
                tenant.service_changed();
                tenant.turns_left -= 1;
                let front = self.weighted_workers.is_none() && tenant.turns_left > 0;
                if !front || tenant.waiting.is_empty() || tenant.active >= tenant.max_active {
                    tenant.turns_left = tenant.weight;
                }
                if let Some(workers) = self.weighted_workers {
                    self.record_start(index, workers);
                }
                self.ready(index, front);
                return Some((index, job.work));
            }
            tenant.turns_left = tenant.weight;
        }
        None
    }
}

impl Inner {
    fn signal(&self, reserved: bool) -> &Notify {
        if reserved {
            &self.reserved_ready
        } else {
            &self.shared_ready
        }
    }

    async fn worker(self: Arc<Self>, reserved: bool, worker: usize) {
        loop {
            // Register before checking the queue, but unregister before running
            // work. Otherwise a busy worker can absorb an idle peer's wakeup.
            let (tenant, job) = {
                let wake = self.signal(reserved).notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                let mut discarded = Vec::new();
                let next = {
                    let mut queues = self.queues.lock().expect("scheduler mutex");
                    let next = queues.pop(reserved, &mut discarded);
                    if next.is_some()
                        && let Some(policy) = &mut queues.elastic
                    {
                        policy.start(worker, Instant::now());
                    }
                    if next.is_some()
                        && let Some(pools) = &mut queues.admission
                    {
                        pools[usize::from(reserved)].start(worker, Instant::now());
                    }
                    if !discarded.is_empty() && queues.all_jobs == 0 {
                        self.drained.notify_waiters();
                    }
                    next
                };
                drop(discarded);
                let Some(job) = next else {
                    wake.await;
                    continue;
                };
                job
            };
            self.signal(reserved).notify_one();
            job.await;
            {
                let mut queues = self.queues.lock().expect("scheduler mutex");
                if let Some(policy) = &mut queues.elastic {
                    policy.finish(worker, Instant::now());
                }
                if let Some(pools) = &mut queues.admission {
                    pools[usize::from(reserved)].finish(worker, Instant::now());
                }
                queues.tenants[tenant].active -= 1;
                queues.tenants[tenant].service_changed();
                tracing::debug!(target: "tiers", index=tenant, active=queues.tenants[tenant].active, "finish");
                queues.all_jobs -= 1;
                queues.ready(tenant, false);
                if queues.all_jobs == 0 {
                    self.drained.notify_waiters();
                }
            }
            self.signal(reserved).notify_one();
        }
    }
}
