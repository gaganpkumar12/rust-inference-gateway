//! Opt-in, process-local gateway metrics. Never use tenant or request IDs as labels.
use crate::scheduler::Scheduler;
use axum::{Router, http::header, routing::get};
use prometheus::{
    HistogramOpts, HistogramVec, IntCounterVec, IntGaugeVec, Registry, TextEncoder,
    register_histogram_vec_with_registry, register_int_counter_vec_with_registry,
    register_int_gauge_vec_with_registry,
};
use std::{net::SocketAddr, sync::Arc};
use tokio::net::TcpListener;

pub(crate) const TIERS: [&str; 4] = ["basic", "pro", "enterprise", "other"];
pub(crate) fn tier_index(weight: u8) -> usize {
    usize::from(weight.saturating_sub(1)).min(TIERS.len() - 1)
}

pub struct Metrics {
    registry: Registry,
    responses: IntCounterVec,
    provider: HistogramVec,
    pub(crate) loans: IntCounterVec,
    pub(crate) starvation: IntCounterVec,
    pub(crate) unserved: IntCounterVec,
    queued: IntGaugeVec,
    active: IntGaugeVec,
    borrowed: IntGaugeVec,
    starved: IntGaugeVec,
}

impl Metrics {
    fn new() -> anyhow::Result<Self> {
        let registry = Registry::new();
        let gauge =
            |name, help| register_int_gauge_vec_with_registry!(name, help, &["tier"], registry);
        let counter =
            |name, help| register_int_counter_vec_with_registry!(name, help, &["tier"], registry);
        let metrics = Self {
            responses: register_int_counter_vec_with_registry!(
                "gateway_responses_total",
                "Inference submissions by final handler outcome, including retries and replays.",
                &["tier", "outcome"],
                registry
            )?,
            provider: register_histogram_vec_with_registry!(
                HistogramOpts::new(
                    "gateway_provider_duration_seconds",
                    "Time awaiting a physical provider invocation, including errors and timeouts."
                )
                .buckets(vec![
                    0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.75, 1., 1.5, 2.5, 5., 8.
                ]),
                &["tier"],
                registry
            )?,
            loans: counter(
                "gateway_borrowed_starts_total",
                "Elastic dispatches starting above the tenant's own share.",
            )?,
            starvation: counter(
                "gateway_starvation_events_total",
                "Continuous demand episodes without a start for at least one second.",
            )?,
            unserved: counter(
                "gateway_unserved_queue_events_total",
                "Episodes with a nonempty queue and zero active workers for a full second.",
            )?,
            queued: gauge(
                "gateway_queue_depth",
                "Requests currently waiting for a worker.",
            )?,
            active: gauge("gateway_active_workers", "Currently executing jobs.")?,
            borrowed: gauge(
                "gateway_borrowed_workers",
                "Elastic workers active above each tenant's own share.",
            )?,
            starved: gauge(
                "gateway_starved_tenants",
                "Tenants demanding work for at least one second without a start.",
            )?,
            registry,
        };
        Ok(metrics)
    }

    pub(crate) fn response(&self, weight: u8, outcome: &str) {
        self.responses
            .with_label_values(&[TIERS[tier_index(weight)], outcome])
            .inc();
    }

    pub(crate) fn invocation(&self, weight: u8, seconds: f64) {
        self.provider
            .with_label_values(&[TIERS[tier_index(weight)]])
            .observe(seconds);
    }

    fn render(&self, scheduler: &Scheduler) -> String {
        for (tier, stats) in TIERS.into_iter().zip(scheduler.snapshot()) {
            if stats.tenants == 0 {
                continue;
            }
            for (gauge, value) in [
                (&self.queued, stats.waiting),
                (&self.active, stats.active),
                (&self.borrowed, stats.borrowed),
                (&self.starved, stats.starved),
            ] {
                gauge.with_label_values(&[tier]).set(value as i64);
            }
        }
        TextEncoder::new()
            .encode_to_string(&self.registry.gather())
            .expect("valid metrics")
    }

    pub async fn serve(addr: SocketAddr, scheduler: Scheduler) -> anyhow::Result<Arc<Self>> {
        anyhow::ensure!(addr.ip().is_loopback(), "METRICS_LISTEN must be loopback");
        let listener = TcpListener::bind(addr).await?;
        let metrics = Arc::new(Self::new()?);
        scheduler.monitor(&metrics);
        let handle = metrics.clone();
        let app = Router::new().route(
            "/metrics",
            get(move || async move {
                (
                    [(
                        header::CONTENT_TYPE,
                        "text/plain; version=0.0.4; charset=utf-8",
                    )],
                    handle.render(&scheduler),
                )
            }),
        );
        tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                tracing::error!(%error,"metrics listener stopped");
            }
        });
        Ok(metrics)
    }

    pub(crate) fn initialize(&self, tier: &str) {
        self.provider.with_label_values(&[tier]);
        for outcome in ["ok", "pending", "queue_timeout", "rejected", "error"] {
            self.responses.with_label_values(&[tier, outcome]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Routing;
    use std::time::Duration;
    use tokio::sync::Semaphore;

    #[tokio::test]
    async fn snapshot_counts_loans_per_tenant_and_does_not_leak_ids() {
        let config: Routing =
            serde_json::from_str(include_str!("../fixtures/weighted-5.json")).unwrap();
        let scheduler = Scheduler::weighted_elastic(config.capacity(), 8, 120, false).unwrap();
        assert!(
            Metrics::serve("0.0.0.0:0".parse().unwrap(), scheduler.clone())
                .await
                .is_err()
        );
        let m = Metrics::new().unwrap();
        scheduler.monitor(&m);
        let gate = Arc::new(Semaphore::new(0));
        let mut tasks = vec![];
        for _ in 0..5 {
            let s = scheduler.clone();
            let wait = gate.clone();
            tasks.push(tokio::spawn(async move {
                s.run("t00", Duration::from_secs(5), async move {
                    wait.acquire().await.unwrap().forget()
                })
                .await
            }));
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let [stats, ..] = scheduler.snapshot();
                if stats.active == 4 && stats.waiting == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        m.invocation(1, 0.45);
        m.response(1, "ok");
        let text = m.render(&scheduler);
        for (metric, count) in [
            ("borrowed_workers", 3),
            ("borrowed_starts_total", 3),
            ("active_workers", 4),
            ("queue_depth", 1),
            ("provider_duration_seconds_count", 1),
        ] {
            assert!(text.contains(&format!("gateway_{metric}{{tier=\"basic\"}} {count}\n")));
        }
        assert!(!text.contains("t00"));
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
        gate.add_permits(5);
        tokio::time::timeout(Duration::from_secs(3), scheduler.drain())
            .await
            .unwrap();
        let [stats, ..] = scheduler.snapshot();
        assert_eq!((stats.borrowed, stats.active, stats.waiting), (0, 0, 0));
    }
}
