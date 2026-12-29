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
    demand: Option<(Instant, Instant)>,
    loans: IntCounter,
    events: IntCounter,
    counted: bool,
}

impl Monitor {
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
        for t in &mut queues.tenants {
            let tier = TIERS[tier_index(t.weight)];
            metrics.initialize(tier);
            t.monitor = Some(Monitor {
                demand: None,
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
            demand: None,
            loans: IntCounter::new("loans", "loans").unwrap(),
            events: IntCounter::new("events", "events").unwrap(),
            counted: false,
        }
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
