//! Two equal tenants, two workers. Each has first claim on one slot.
//! A loan never changes a hard concurrency cap or cancels a running job.
use std::time::{Duration, Instant};

const IDLE: Duration = Duration::from_secs(3);
const HISTORY: usize = 12;
const MIN_COMPLETIONS: usize = 6;

#[derive(Default)]
struct Arrivals {
    last: Option<Instant>,
    gaps: [Duration; 3],
    wait: Duration,
}

pub(super) struct Elastic {
    since: Instant,
    arrivals: [Arrivals; 2],
    running: [Option<Instant>; 2],
    durations: [Duration; HISTORY],
    cursor: usize,
}

impl Elastic {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            since: now,
            arrivals: Default::default(),
            running: [None; 2],
            durations: [Duration::ZERO; HISTORY],
            cursor: 0,
        }
    }

    pub(super) fn arrive(&mut self, tenant: usize, now: Instant, wait: Duration) {
        let arrivals = &mut self.arrivals[tenant];
        if let Some(last) = arrivals.last {
            let gap = now.duration_since(last);
            if gap >= IDLE {
                arrivals.gaps.fill(Duration::ZERO);
            } else {
                arrivals.gaps.rotate_right(1);
                arrivals.gaps[0] = gap;
            }
        }
        arrivals.last = Some(now);
        arrivals.wait = wait;
    }

    pub(super) fn start(&mut self, worker: usize, now: Instant) {
        self.running[worker] = Some(now);
    }

    pub(super) fn finish(&mut self, worker: usize, now: Instant) {
        let started = self.running[worker].take().expect("busy worker");
        self.durations[self.cursor] = now.duration_since(started);
        self.cursor = (self.cursor + 1) % HISTORY;
    }

    // Called only for a second slot, with one running job and no waiting peer.
    pub(super) fn can_lend(&self, peer: usize, now: Instant) -> bool {
        let arrivals = &self.arrivals[peer];
        let idle = now.duration_since(arrivals.last.unwrap_or(self.since));
        if idle >= IDLE {
            // An unexpected return gets the next free worker. In-flight jobs
            // remain non-preemptible, so the first return can still time out.
            return true;
        }
        let gap = *arrivals.gaps.iter().min().unwrap();
        if idle >= gap || self.durations[MIN_COMPLETIONS - 1].is_zero() {
            return false;
        }
        let Some(start) = self.running.iter().flatten().next() else {
            return false;
        };
        // Either worker can serve the peer. Only rely on the existing job,
        // whose elapsed time is known. Leave half the queue budget for jitter.
        let slowest = *self.durations.iter().max().unwrap();
        let elapsed = now.duration_since(*start);
        elapsed < slowest && slowest - elapsed <= (gap - idle).saturating_add(arrivals.wait / 2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const WAIT: Duration = Duration::from_millis(150);
    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn trained() -> (Elastic, Instant) {
        let first = Instant::now();
        let mut e = Elastic::new(first);
        for n in 0..=3 {
            e.arrive(1, first + ms(500 * n), WAIT);
        }
        let mut now = first;
        for _ in 0..MIN_COMPLETIONS {
            e.start(0, now);
            now += ms(250);
            e.finish(0, now);
        }
        (e, now)
    }

    #[test]
    fn forecast_uses_running_job_age_and_preserves_half_of_queue_budget() {
        let (mut e, now) = trained();
        // Next offer in 500 ms. A 250 ms job starting at +325 can finish
        // exactly 75 ms after that offer. Starting 1 ms later is too risky.
        e.start(0, now + ms(325));
        assert!(e.can_lend(1, now + ms(440)));
        e.start(0, now + ms(326));
        assert!(!e.can_lend(1, now + ms(440)));
        assert!(!e.can_lend(1, now + ms(500)));
    }

    #[test]
    fn burst_or_service_spike_stops_loans() {
        let (mut e, now) = trained();
        e.start(0, now);
        assert!(e.can_lend(1, now));
        e.arrive(1, now + ms(50), WAIT);
        assert!(!e.can_lend(1, now + ms(50)));
        let (mut e, now) = trained();
        e.start(0, now);
        e.finish(0, now + ms(800));
        e.arrive(1, now + ms(800), WAIT);
        e.start(0, now + ms(800));
        assert!(!e.can_lend(1, now + ms(800)));
    }

    #[test]
    fn cold_overdue_and_reactivated_tenants_keep_their_slot() {
        let now = Instant::now();
        let mut e = Elastic::new(now);
        e.start(0, now);
        assert!(!e.can_lend(1, now));
        assert!(e.can_lend(1, now + IDLE));
        e.arrive(1, now + IDLE, WAIT);
        assert!(!e.can_lend(1, now + IDLE));
        let (mut e, now) = trained();
        e.start(0, now);
        assert!(!e.can_lend(1, now + ms(251)));
        assert!(e.can_lend(1, now + IDLE));
        e.arrive(1, now + IDLE, WAIT);
        e.start(0, now + IDLE);
        assert!(!e.can_lend(1, now + IDLE));
    }
}
