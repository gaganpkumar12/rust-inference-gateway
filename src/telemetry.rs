#[cfg(feature = "cloud-telemetry")]
mod cloud {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_sdk::{
        Resource,
        trace::{Sampler, SdkTracerProvider},
    };
    use std::{env, time::Duration};
    use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

    pub struct Telemetry(Option<SdkTracerProvider>);

    impl Telemetry {
        pub fn init(service: &str) -> anyhow::Result<Self> {
            let filter =
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
            let logs = tracing_subscriber::fmt::layer().json();
            let provider = if let Ok(endpoint) = env::var("OTEL_EXPORTER_OTLP_ENDPOINT") {
                let rate: f64 = env::var("TRACE_SAMPLE_RATE")
                    .unwrap_or_else(|_| "0.05".into())
                    .parse()?;
                anyhow::ensure!((0.0..=1.0).contains(&rate), "invalid TRACE_SAMPLE_RATE");
                let exporter = opentelemetry_otlp::SpanExporter::builder()
                    .with_tonic()
                    .with_endpoint(endpoint)
                    .with_timeout(Duration::from_secs(2))
                    .build()?;
                Some(
                    SdkTracerProvider::builder()
                        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                            rate,
                        ))))
                        .with_resource(
                            Resource::builder()
                                .with_service_name(format!("gateway-{service}"))
                                .build(),
                        )
                        .with_batch_exporter(exporter)
                        .build(),
                )
            } else {
                None
            };
            let spans = provider.as_ref().map(|provider| {
                tracing_opentelemetry::layer().with_tracer(provider.tracer("inference-gateway"))
            });
            tracing_subscriber::registry()
                .with(filter)
                .with(logs)
                .with(spans)
                .try_init()
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
            Ok(Self(provider))
        }
    }

    impl Drop for Telemetry {
        fn drop(&mut self) {
            if let Some(provider) = &self.0 {
                let _ = provider.shutdown();
            }
        }
    }
}

#[cfg(feature = "cloud-telemetry")]
pub use cloud::Telemetry;

#[cfg(not(feature = "cloud-telemetry"))]
pub struct Telemetry;

#[cfg(not(feature = "cloud-telemetry"))]
impl Telemetry {
    pub fn init(_: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(
            std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none(),
            "an OTLP endpoint requires the cloud-telemetry build feature"
        );
        let filter = tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .try_init()
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        Ok(Self)
    }
}
