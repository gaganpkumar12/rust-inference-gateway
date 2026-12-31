//! Count starvation separately for each tenant before grouping by tier.
use super::{Duration, Instant, Scheduler};
use crate::metrics::{Metrics, TIERS, tier_index};
use prometheus::IntCounter;

const WINDOW: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(crate) struct Snapshot {
    pub tenants: usize,
    pub waiting: usize,
    pub active: usize,
    pub borrowed: usize,
    pub starved: usize,
}

pub(super) struct Monitor {
    index: usize,
    active: usize,
    empty_since: Option<Instant>,
    demand: Option<(Instant, Instant)>,
    loans: IntCounter,
    events: IntCounter,
    unserved: IntCounter,
    unserved_since: Option<(Instant, bool)>,
    counted: bool,
}

impl Monitor {
    // Separate continuous queue deprivation from the existing offer-based
    // start gap. Check the previous interval before closing it: a scrape
    // may never occur between the one-second boundary and the next start.
    pub(super) fn service(&mut self, now: Instant, waiting: bool, active: usize) {
        if let Some((since, counted)) = &mut self.unserved_since
            && !*counted
            && now.duration_since(*since) >= WINDOW
        {
            self.unserved.inc();
            *counted = true;
        }
        self.active = active;
        if waiting {
            self.empty_since = None;
        } else {
            self.empty_since.get_or_insert(now);
        }
        if waiting && active == 0 {
            self.unserved_since.get_or_insert((now, false));
        } else {
            self.unserved_since = None;
        }
    }

    // A new offer after an idle gap starts a fresh demand interval.
    pub(super) fn offer(&mut self, now: Instant, waiting: bool) {
        let first = match self.demand {
            Some((first, last)) if waiting || now.duration_since(last) <= WINDOW => first,
            _ => {
                self.counted = false;
                now
            }
        };
        self.demand = Some((first, now));
        self.check(now, true);
    }

    pub(super) fn check(&mut self, now: Instant, waiting: bool) -> bool {
        let starved = self.demand.is_some_and(|(first, last)| {
            (waiting || now.duration_since(last) <= WINDOW)
                && now.duration_since(first) >= WINDOW
                && (waiting || last.duration_since(first) >= WINDOW)
        });
        if starved && !self.counted {
            // Capture the state before a new offer enters the queue. The
            // anonymous index is diagnostic only, never a Prometheus label.
            if let Some((first, _)) = self.demand {
                tracing::debug!(target: "start_gaps", index = self.index, active = self.active,
                    gap_ms = now.duration_since(first).as_millis() as u64,
                    empty_ms = self.empty_since.map_or(0, |at| now.duration_since(at.max(first)).as_millis() as u64),
                    "start gap");
            }
            self.events.inc();
            self.counted = true;
        }
        starved
    }

    pub(super) fn start(&mut self, now: Instant, still_queued: bool, borrowed: bool) {
        self.check(now, true);
        self.demand = still_queued.then_some((now, now));
        self.counted = false;
        if borrowed {
            self.loans.inc();
        }
    }
}

impl Scheduler {
    pub(crate) fn monitor(&self, metrics: &Metrics) {
        let mut queues = self.inner.queues.lock().expect("scheduler mutex");
        for (index, t) in queues.tenants.iter_mut().enumerate() {
            let tier = TIERS[tier_index(t.weight)];
            metrics.initialize(tier);
            t.monitor = Some(Monitor {
                index,
                active: t.active,
                empty_since: t.waiting.is_empty().then(Instant::now),
                demand: None,
                unserved: metrics.unserved.with_label_values(&[tier]),
                unserved_since: None,
                counted: false,
                loans: metrics.loans.with_label_values(&[tier]),
                events: metrics.starvation.with_label_values(&[tier]),
            });
        }
    }

    pub(crate) fn snapshot(&self) -> [Snapshot; TIERS.len()] {
        let mut result: [Snapshot; TIERS.len()] = Default::default();
        let mut queues = self.inner.queues.lock().expect("scheduler mutex");
        let elastic = queues.elastic.is_some() || queues.weighted_workers.is_some();
        let now = Instant::now();
        for t in &mut queues.tenants {
            let stats = &mut result[tier_index(t.weight)];
            stats.tenants += 1;
            stats.waiting += t.waiting.len();
            stats.active += t.active;
            if elastic {
                stats.borrowed += t.active.saturating_sub(usize::from(t.weight));
            }
            if let Some(m) = &mut t.monitor {
                m.service(now, !t.waiting.is_empty(), t.active);
                stats.starved += usize::from(m.check(now, !t.waiting.is_empty()));
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn probe() -> Monitor {
        Monitor {
            index: 0,
            active: 0,
            empty_since: None,
            demand: None,
            loans: IntCounter::new("loans", "loans").unwrap(),
            unserved: IntCounter::new("unserved", "unserved").unwrap(),
            unserved_since: None,
            events: IntCounter::new("events", "events").unwrap(),
            counted: false,
        }
    }

    #[test]
    fn service_requires_continuous_wait_without_any_worker() {
        let t = Instant::now();
        let mut m = probe();
        m.service(t, true, 1);
        m.service(t + WINDOW, true, 0);
        m.service(t + WINDOW + WINDOW / 2, false, 0);
        m.service(t + WINDOW * 2, true, 0);
        assert_eq!(m.unserved.get(), 0);
        m.service(t + WINDOW * 3, true, 0);
        m.service(t + WINDOW * 4, true, 0);
        m.service(t + WINDOW * 4, true, 1);
        assert_eq!(m.unserved.get(), 1);
        m.service(t + WINDOW * 5, true, 0);
        m.service(t + WINDOW * 6, false, 0);
        assert_eq!(m.unserved.get(), 2);
    }

    #[test]
    fn replay_gap_does_not_mean_a_continuously_deprived_queue() {
        let t = Instant::now();
        let mut m = probe();
        // The two short-lived waits overlap previously running work.
        for ms in [0, 214] {
            let now = t + Duration::from_millis(ms);
            m.offer(now, false);
            m.service(now, true, 2);
            m.service(now + Duration::from_millis(150), false, 2);
        }
        let next = t + Duration::from_millis(1010);
        m.offer(next, false);
        m.service(next, true, 0);
        m.start(next + Duration::from_millis(3), false, false);
        m.service(next + Duration::from_millis(3), false, 1);
        assert_eq!(m.events.get(), 1);
        assert_eq!(m.unserved.get(), 0);
    }

    #[test]
    fn separates_real_demand_gaps_from_idle_time() {
        let mut m = probe();
        let t = Instant::now();
        m.offer(t, false);
        assert!(!m.check(t + WINDOW, false));
        m.offer(t + WINDOW * 4, false);
        assert!(!m.check(t + WINDOW * 4, true));
        m.offer(t + WINDOW * 4 + WINDOW / 2, false);
        m.offer(t + WINDOW * 5, false);
        assert!(m.check(t + WINDOW * 5, false));
        assert_eq!(m.events.get(), 1);
        m.start(t + WINDOW * 5, false, true);
        assert_eq!(m.loans.get(), 1);
        assert!(!m.check(t + WINDOW * 6, false));
        m.offer(t + WINDOW * 7, false);
        assert!(m.check(t + WINDOW * 8, true));
        m.start(t + WINDOW * 8, true, false);
        assert_eq!(m.events.get(), 2);
        assert!(!m.check(t + WINDOW * 8, true));
    }
}
