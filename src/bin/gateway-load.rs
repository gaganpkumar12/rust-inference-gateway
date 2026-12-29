use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use std::{
    env,
    fs::File,
    io::{BufWriter, Write},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Semaphore, mpsc},
    time::Instant,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    base_url: String,
    token_env: String,
    weight: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    run_id: String,
    worker_id: String,
    seed: u64,
    provider: String,
    start_unix_ms: u64,
    warmup_seconds: u64,
    steady_seconds: u64,
    offered_per_second: u64,
    #[serde(default)]
    offer_offsets_ms: Option<Vec<u64>>,
    deadline_ms: u64,
    max_in_flight: usize,
    prompt_bytes: usize,
    #[serde(default)]
    prompt_prefixes: Vec<String>,
    max_tokens: u32,
    targets: Vec<Target>,
}

#[derive(Serialize)]
struct Sample {
    ordinal: u64,
    scheduled_unix_ms: u64,
    steady: bool,
    target: usize,
    status: u16,
    scheduling_lag_ms: u64,
    end_to_end_ms: u64,
    request_id: Option<String>,
    attempt_id: Option<String>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct Inference {
    request_id: Option<String>,
    state: Option<String>,
    result: Option<InferenceResult>,
    error: Option<InferenceError>,
}

#[derive(Deserialize)]
struct InferenceError {
    code: String,
}

#[derive(Deserialize)]
struct InferenceResult {
    attempt_id: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = env::args().collect();
    ensure!(
        args.len() == 3,
        "usage: gateway-load MANIFEST.json RESULTS.jsonl"
    );
    let manifest: Manifest = serde_json::from_reader(File::open(&args[1])?)?;
    ensure!(
        !manifest.targets.is_empty()
            && manifest.offered_per_second > 0
            && (1..=86_400).contains(&manifest.steady_seconds)
            && manifest.warmup_seconds <= 3600
            && (1..=10_000).contains(&manifest.max_in_flight)
            && (1..=50_000).contains(&manifest.deadline_ms)
            && (1..=8192).contains(&manifest.prompt_bytes)
            && manifest.max_tokens > 0,
        "invalid workload bounds"
    );
    ensure!(
        [&manifest.run_id, &manifest.worker_id]
            .iter()
            .all(|s| !s.is_empty()
                && s.len() <= 40
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')),
        "invalid run or worker ID"
    );
    ensure!(
        manifest.provider == "stub",
        "this capacity driver is for a stub deployment"
    );
    let seconds = manifest.warmup_seconds + manifest.steady_seconds;
    let total = if let Some(offsets) = &manifest.offer_offsets_ms {
        ensure!(
            !offsets.is_empty()
                && offsets.windows(2).all(|pair| pair[0] < pair[1])
                && offsets.last().is_some_and(|&last| last < seconds * 1000)
                && offsets.len() as u64 == seconds * manifest.offered_per_second.min(100_000),
            "invalid explicit offer schedule"
        );
        offsets.len() as u64
    } else {
        seconds
            .checked_mul(manifest.offered_per_second)
            .context("too many scheduled requests")?
    };
    ensure!(
        manifest.offered_per_second <= 100_000,
        "split workload among calibrated generators"
    );

    let targets = manifest
        .targets
        .into_iter()
        .map(|target| {
            ensure!(target.weight > 0, "target weight must be positive");
            let base = reqwest::Url::parse(&target.base_url)?;
            ensure!(
                base.scheme() == "https"
                    || matches!(base.host_str(), Some("127.0.0.1" | "localhost")),
                "use TLS outside loopback"
            );
            let token = env::var(&target.token_env)
                .with_context(|| format!("missing {}", target.token_env))?;
            Ok((base.join("/v1/inference")?, token, u64::from(target.weight)))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let total_weight: u64 = targets.iter().map(|target| target.2).sum();

    let wall_ms: u64 = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?;
    let lead = manifest
        .start_unix_ms
        .checked_sub(wall_ms)
        .context("scheduled start has already passed")?;
    let start = Instant::now() + Duration::from_millis(lead);
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(manifest.max_in_flight)
        .connect_timeout(Duration::from_secs(3))
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let prefixes = if manifest.prompt_prefixes.is_empty() {
        vec![String::new()]
    } else {
        manifest.prompt_prefixes
    };
    ensure!(prefixes.len() <= 32, "too many prompt variants");
    let bodies = prefixes
        .iter()
        .map(|prefix| {
            ensure!(
                prefix.len() <= manifest.prompt_bytes,
                "prefix must fit in the target prompt size"
            );
            serde_json::to_vec(&serde_json::json!({
                "prompt": format!("{prefix}{}", "x".repeat(manifest.prompt_bytes - prefix.len())),
                "max_tokens": manifest.max_tokens
            }))
            .map_err(Into::into)
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let permits = Arc::new(Semaphore::new(manifest.max_in_flight));
    let (sender, mut receiver) = mpsc::channel::<Sample>(manifest.max_in_flight * 2);
    let out = File::options()
        .create_new(true)
        .write(true)
        .open(&args[2])?;
    let writer = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
        let mut out = BufWriter::with_capacity(1024 * 1024, out);
        while let Some(sample) = receiver.blocking_recv() {
            serde_json::to_writer(&mut out, &sample)?;
            out.write_all(b"\n")?;
        }
        out.flush()?;
        Ok(())
    });

    for ordinal in 0..total {
        let offset = if let Some(offsets) = &manifest.offer_offsets_ms {
            Duration::from_millis(offsets[ordinal as usize])
        } else {
            Duration::from_nanos(
                (u128::from(ordinal) * 1_000_000_000 / u128::from(manifest.offered_per_second))
                    .try_into()?,
            )
        };
        let scheduled = start + offset;
        tokio::time::sleep_until(scheduled).await;
        let steady = offset.as_secs() >= manifest.warmup_seconds;
        let mut bucket = mix(ordinal ^ manifest.seed) % total_weight;
        let target = targets
            .iter()
            .position(|(_, _, weight)| {
                if bucket < *weight {
                    return true;
                }
                bucket -= weight;
                false
            })
            .expect("positive total weight");
        let lag_ms = millis(scheduled.elapsed());
        let mut sample = Sample {
            ordinal,
            scheduled_unix_ms: manifest.start_unix_ms + millis(offset),
            steady,
            target,
            status: 0,
            scheduling_lag_ms: lag_ms,
            end_to_end_ms: lag_ms,
            request_id: None,
            attempt_id: None,
            error: None,
        };
        if lag_ms >= manifest.deadline_ms {
            sample.error = Some("driver_lag".into());
            sender.send(sample).await?;
            continue;
        }
        let Ok(permit) = Arc::clone(&permits).try_acquire_owned() else {
            sample.error = Some("driver_capacity".into());
            sender.send(sample).await?;
            continue;
        };
        let (url, token, _) = &targets[target];
        let key = format!("{}-{}-{ordinal}", manifest.run_id, manifest.worker_id);
        let request = client
            .post(url.clone())
            .bearer_auth(token)
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", key)
            .body(bodies[(ordinal % bodies.len() as u64) as usize].clone());
        let cutoff = scheduled + Duration::from_millis(manifest.deadline_ms);
        let sender = sender.clone();
        tokio::spawn(async move {
            let _permit = permit;
            // Keep the cutoff relative to the scheduled offer, including driver lag.
            // A transport failure, a late body and a request never sent are distinct.
            let outcome = tokio::time::timeout_at(cutoff, async {
                let response = request.send().await.map_err(|e| {
                    if e.is_connect() {
                        "connect_error"
                    } else {
                        "send_error"
                    }
                })?;
                sample.status = response.status().as_u16();
                let response = response
                    .json::<Inference>()
                    .await
                    .map_err(|_| "invalid_response")?;
                sample.request_id = response.request_id;
                sample.error = response.error.map(|error| error.code);
                if response.state.as_deref() == Some("completed") {
                    sample.attempt_id = response.result.map(|result| result.attempt_id);
                }
                Ok::<_, &str>(())
            })
            .await;
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(reason)) => sample.error = Some(reason.into()),
                Err(_) if sample.status == 0 => sample.error = Some("headers_deadline".into()),
                Err(_) => sample.error = Some("body_deadline".into()),
            }
            sample.end_to_end_ms = millis(scheduled.elapsed());
            let _ = sender.send(sample).await;
        });
    }
    drop(sender);
    writer.await??;
    Ok(())
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

fn mix(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
    value ^ (value >> 31)
}
