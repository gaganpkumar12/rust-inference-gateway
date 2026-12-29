use crate::{accounting::Limits, auth::valid_tenant, scheduler::TenantCapacity};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LaneGrant {
    pub generation: u64,
    pub budget_units: u64,
    pub slots: u32,
}

impl LaneGrant {
    pub fn limits(&self) -> Limits {
        Limits::new(self.budget_units, self.slots)
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TenantRoute {
    pub weight: u8,
    pub queue_limit: usize,
    pub max_active: usize,
    pub reserved: bool,
    #[serde(default = "default_rate")]
    pub rate_per_second: u64,
    #[serde(default = "default_burst")]
    pub rate_burst: u64,
    pub lanes: Vec<LaneGrant>,
}

fn default_rate() -> u64 {
    1000
}

fn default_burst() -> u64 {
    100
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Routing {
    pub tenants: BTreeMap<String, TenantRoute>,
    #[serde(default)]
    pub elastic_borrowing: bool,
    pub shared_workers: usize,
    pub reserved_workers: usize,
    pub shared_queue: usize,
    pub operator_tenant: String,
}

impl Routing {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.tenants.is_empty()
                && self.shared_workers > 0
                && self.shared_queue > 0
                && valid_tenant(&self.operator_tenant),
            "invalid routing"
        );
        for (id, tenant) in &self.tenants {
            anyhow::ensure!(
                valid_tenant(id)
                    && tenant.weight > 0
                    && tenant.weight <= 32
                    && tenant.queue_limit > 0
                    && tenant.max_active > 0
                    && tenant.rate_per_second > 0
                    && tenant.rate_burst > 0
                    && (!tenant.reserved || self.reserved_workers > 0)
                    && (1..=128).contains(&tenant.lanes.len())
                    && tenant.lanes.iter().all(|lane| lane.generation > 0),
                "invalid route for {id}"
            );
        }
        Ok(())
    }

    pub fn capacity(&self) -> Vec<TenantCapacity> {
        self.tenants
            .iter()
            .map(|(name, route)| TenantCapacity {
                tenant: name.clone(),
                weight: route.weight,
                queue_limit: route.queue_limit,
                max_active: route.max_active,
                reserved: route.reserved,
                rate_per_second: route.rate_per_second,
                rate_burst: route.rate_burst,
            })
            .collect()
    }

    pub fn route(&self, tenant: &str, request: &str) -> Option<(u32, &LaneGrant)> {
        let route = self.tenants.get(tenant)?;
        let prefix = request.get(..8)?;
        let hash = u32::from_str_radix(prefix, 16).ok()?;
        let lane = hash % route.lanes.len() as u32;
        Some((lane, &route.lanes[lane as usize]))
    }
}
