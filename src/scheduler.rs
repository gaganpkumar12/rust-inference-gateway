use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{Notify, oneshot};

type Job = Pin<Box<dyn Future<Output = ()> + Send>>;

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

struct Queues {
    tenants: Vec<TenantQueue>,
    indexes: HashMap<String, usize>,
    shared_ready: VecDeque<usize>,
    reserved_ready: VecDeque<usize>,
    shared_waiting: usize,
    max_waiting: usize,
    all_jobs: usize,
}

struct TenantQueue {
    waiting: VecDeque<Job>,
    queue_limit: usize,
    max_active: usize,
    active: usize,
    reserved: bool,
    ready: bool,
    weight: u8,
    turns_left: u8,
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
        let mut queues = Queues {
            tenants: vec![],
            indexes: HashMap::new(),
            shared_ready: VecDeque::new(),
            reserved_ready: VecDeque::new(),
            shared_waiting: 0,
            max_waiting,
            all_jobs: 0,
        };
        for config in capacity {
            let index = queues.tenants.len();
            queues.indexes.insert(config.tenant, index);
            let burst = u128::from(config.rate_burst) * TOKEN_SCALE;
            queues.tenants.push(TenantQueue {
                waiting: VecDeque::new(),
                queue_limit: config.queue_limit,
                active: 0,
                max_active: config.max_active,
                reserved: config.reserved,
                ready: false,
                weight: config.weight,
                turns_left: config.weight,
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
            for _ in 0..count {
                tokio::spawn(Arc::clone(&inner).worker(reserved));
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
        let (started, queued) = oneshot::channel();
        let (complete, result) = oneshot::channel();
        let job = Box::pin(async move {
            if started.send(()).is_ok() {
                let _ = complete.send(work.await);
            }
        });
        let reserved = {
            let mut queues = self.inner.queues.lock().expect("scheduler mutex");
            let index = *queues.indexes.get(tenant).ok_or(QueueError::Closed)?;
            let tenant = &mut queues.tenants[index];
            let reserved = tenant.reserved;
            if !tenant.take_token() {
                return Err(QueueError::TenantRate);
            }
            if tenant.waiting.len() >= tenant.queue_limit {
                return Err(QueueError::TenantFull);
            }
            if !reserved {
                if queues.shared_waiting >= queues.max_waiting {
                    return Err(QueueError::GlobalFull);
                }
                queues.shared_waiting += 1;
            }
            queues.tenants[index].waiting.push_back(job);
            queues.all_jobs += 1;
            queues.ready(index, false);
            reserved
        };
        self.inner.signal(reserved).notify_one();
        match tokio::time::timeout(max_wait, queued).await {
            Ok(Ok(())) => result.await.map_err(|_| QueueError::Closed),
            Ok(Err(_)) => Err(QueueError::Closed),
            Err(_) => Err(QueueError::Expired),
        }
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

    fn pop(&mut self, reserved: bool) -> Option<(usize, Job)> {
        let index = self.ring(reserved).pop_front()?;
        let tenant = &mut self.tenants[index];
        tenant.ready = false;
        tenant.active += 1;
        let job = tenant
            .waiting
            .pop_front()
            .expect("ready tenant has queued work");
        tenant.turns_left -= 1;
        let front = tenant.turns_left > 0;
        if !front || tenant.waiting.is_empty() || tenant.active >= tenant.max_active {
            tenant.turns_left = tenant.weight;
        }
        if !reserved {
            self.shared_waiting -= 1;
        }
        self.ready(index, front);
        Some((index, job))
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

    async fn worker(self: Arc<Self>, reserved: bool) {
        loop {
            let wake = self.signal(reserved).notified();
            tokio::pin!(wake);
            wake.as_mut().enable();
            let next = self.queues.lock().expect("scheduler mutex").pop(reserved);
            if let Some((tenant, job)) = next {
                self.signal(reserved).notify_one();
                job.await;
                {
                    let mut queues = self.queues.lock().expect("scheduler mutex");
                    queues.tenants[tenant].active -= 1;
                    queues.all_jobs -= 1;
                    queues.ready(tenant, false);
                    if queues.all_jobs == 0 {
                        self.drained.notify_waiters();
                    }
                }
                self.signal(reserved).notify_one();
            } else {
                wake.await;
            }
        }
    }
}
