//! Weighted concurrency with one protected first slot per tenant.
//! Additional slots may move between tenants at live job boundaries.
use super::{Policy, Queues, Scheduler, TenantCapacity};
use std::collections::HashSet;

impl Scheduler {
    pub fn weighted_elastic(
        capacity: Vec<TenantCapacity>,
        workers: usize,
        max_waiting: usize,
        adaptive: bool,
    ) -> anyhow::Result<Self> {
        let mut names = HashSet::new();
        anyhow::ensure!(
            capacity.len() >= 3
                && workers > capacity.len()
                && capacity.iter().all(|t| {
                    names.insert(&t.tenant)
                        && !t.reserved
                        && (1..=32).contains(&t.weight)
                        && t.max_active >= usize::from(t.weight)
                        && t.queue_limit > 0
                })
                && capacity
                    .iter()
                    .map(|t| usize::from(t.weight))
                    .sum::<usize>()
                    == workers
                && capacity
                    .iter()
                    .try_fold(0usize, |n, t| n.checked_add(t.queue_limit))
                    .is_some_and(|n| n <= max_waiting),
            "weighted borrowing needs distinct shared tenants, one worker per weight unit, extra capacity and queue headroom"
        );
        Ok(Self::build(
            capacity,
            workers,
            0,
            max_waiting,
            adaptive,
            Policy::Weighted,
        ))
    }
}

impl Queues {
    // Remember three worker rotations, measured in real starts. No credits
    // accumulate while a tenant is idle. Expired jobs never reach this path.
    pub(super) fn record_start(&mut self, index: usize, workers: usize) {
        if self.recent.len() == workers.saturating_mul(3) {
            let oldest = self.recent.pop_front().expect("nonempty history");
            self.tenants[oldest].recent_starts -= 1;
        }
        self.recent.push_back(index);
        self.tenants[index].recent_starts += 1;
    }

    pub(super) fn weighted_position(&self, workers: usize) -> Option<usize> {
        // Never lend a tenant's first slot. At most W-N running jobs may
        // be second or subsequent jobs, even if some tenants are idle.
        let used: usize = self
            .tenants
            .iter()
            .map(|t| t.active.saturating_sub(1))
            .sum();
        let extra = used < workers - self.tenants.len();
        // Below entitlement, preserve active/weight. For two borrowers,
        // compare starts per (2 * weight + 1): one unit for burst access
        // plus two units per tier weight. Cross-products avoid rounding. Equal scores
        // fall back to occupancy, then the original FIFO order.
        self.shared_ready
            .iter()
            .enumerate()
            .filter(|&(_, &i)| extra || self.tenants[i].active == 0)
            .min_by(|&(_, &a), &(_, &b)| {
                let x = &self.tenants[a];
                let y = &self.tenants[b];
                if x.active >= usize::from(x.weight) && y.active >= usize::from(y.weight) {
                    let recent = (x.recent_starts as u128 * (1 + 2 * u128::from(y.weight)))
                        .cmp(&(y.recent_starts as u128 * (1 + 2 * u128::from(x.weight))));
                    if !recent.is_eq() {
                        return recent;
                    }
                }
                (x.active as u128 * u128::from(y.weight))
                    .cmp(&(y.active as u128 * u128::from(x.weight)))
            })
            .map(|(pos, _)| pos)
    }
}
