use std::time::{Duration, Instant};

const WINDOW: usize = 8;
const STALE: Duration = Duration::from_secs(2);

/// Service time covers an occupied worker, excluding time in the queue.
/// One instance per worker pool, protected by the scheduler's existing mutex.
pub(super) struct Pool {
    starts: Vec<Option<Instant>>,
    recent: [Duration; WINDOW],
    cursor: usize,
    last_completion: Option<Instant>,
    total_weight: u64,
}

impl Pool {
    pub(super) fn new(workers: usize, total_weight: u64) -> Self {
        Self {
            starts: vec![None; workers],
            recent: [Duration::ZERO; WINDOW],
            cursor: 0,
            last_completion: None,
            total_weight,
        }
    }

    pub(super) fn start(&mut self, worker: usize, now: Instant) {
        self.starts[worker] = Some(now);
    }

    pub(super) fn finish(&mut self, worker: usize, now: Instant) {
        let start = self.starts[worker].take().expect("active worker");
        if !self.fresh(now) {
            self.recent.fill(Duration::ZERO);
        }
        self.recent[self.cursor] = now.duration_since(start);
        self.cursor = (self.cursor + 1) % WINDOW;
        self.last_completion = Some(now);
    }

    fn fresh(&self, now: Instant) -> bool {
        self.last_completion
            .is_some_and(|last| now.duration_since(last) < STALE)
    }

    pub(super) fn predicted_miss(
        &self,
        now: Instant,
        max_wait: Duration,
        active: usize,
        weight: u8,
    ) -> bool {
        // Protect tenants using less than their weighted share, including a
        // quiet tenant arriving during another tenant's burst.
        if (active as u128) * u128::from(self.total_weight)
            < (self.starts.len() as u128) * u128::from(weight)
            || !self.fresh(now)
            || self.starts.is_empty()
        {
            return false;
        }
        // Optimistic forecast: fastest of the last eight completions, no
        // backlog penalty and 10% extra time. Zeroes disable cold predictions.
        let fastest = *self.recent.iter().min().unwrap();
        let threshold = max_wait.saturating_add(max_wait / 10);
        fastest > threshold
            && self.starts.iter().all(|start| {
                start.is_some_and(|at| fastest.saturating_sub(now.duration_since(at)) > threshold)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SERVICE: Duration = Duration::from_millis(250);
    const WAIT: Duration = Duration::from_millis(150);

    fn trained(pool: &mut Pool, samples: usize) -> Instant {
        let mut now = Instant::now();
        for _ in 0..samples {
            pool.start(0, now);
            now += SERVICE;
            pool.finish(0, now);
        }
        now
    }

    #[test]
    fn cold_idle_and_nearly_finished_workers_accept() {
        let mut pool = Pool::new(2, 2);
        let mut now = trained(&mut pool, WINDOW - 1);
        pool.start(0, now);
        pool.start(1, now);
        assert!(!pool.predicted_miss(now, WAIT, 1, 1));
        now += SERVICE;
        pool.finish(0, now);
        pool.finish(1, now);
        pool.start(0, now);
        assert!(!pool.predicted_miss(now, WAIT, 1, 1));
        pool.start(1, now);
        assert!(pool.predicted_miss(now, WAIT, 1, 1));
        // 250 - 85 = 165 ms, exactly the 150 ms allowance plus its safety margin.
        assert!(!pool.predicted_miss(now + Duration::from_millis(85), WAIT, 1, 1));
        assert!(!pool.predicted_miss(now, Duration::MAX, 1, 1));
    }

    #[test]
    fn protects_underrepresented_tenant_without_picking_a_favorite() {
        let mut pool = Pool::new(3, 3);
        let now = trained(&mut pool, WINDOW);
        for worker in 0..3 {
            pool.start(worker, now);
        }
        assert!(!pool.predicted_miss(now, WAIT, 0, 1));
        assert!(!pool.predicted_miss(now, WAIT, 1, 2));
        assert!(pool.predicted_miss(now, WAIT, 2, 2));
        assert!(pool.predicted_miss(now, WAIT, 1, 1));
    }

    #[test]
    fn adapts_to_faster_service_and_forgets_stale_history() {
        let mut pool = Pool::new(1, 1);
        let now = trained(&mut pool, WINDOW);
        pool.start(0, now);
        assert!(pool.predicted_miss(now, WAIT, 1, 1));
        let fast = now + Duration::from_millis(20);
        pool.finish(0, fast);
        pool.start(0, fast);
        assert!(!pool.predicted_miss(fast, WAIT, 1, 1));
        // With eight slow samples again, an old observation must no longer
        // enable predictions, even when the next completion is also slow.
        let mut pool = Pool::new(1, 1);
        let slow = trained(&mut pool, WINDOW);
        pool.start(0, slow);
        let later = slow + STALE;
        pool.finish(0, later);
        pool.start(0, later);
        assert!(!pool.predicted_miss(later, WAIT, 1, 1));
    }
}
