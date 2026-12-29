use rust_inference_gateway::scheduler::{QueueError, Scheduler, TenantCapacity};
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};

fn tenant(name: &str) -> TenantCapacity {
    TenantCapacity {
        tenant: name.into(),
        weight: 1,
        queue_limit: 10,
        max_active: 8,
        reserved: false,
        rate_per_second: 100,
        rate_burst: 100,
    }
}

const LONG: Duration = Duration::from_secs(5);

// Drive each submission to its first suspension in a known order, without sleeps.
async fn enqueue<T>(future: impl Future<Output = T>) -> Pin<Box<impl Future<Output = T>>> {
    let mut task = Box::pin(future);
    poll_fn(|cx| {
        assert!(task.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    task
}

#[tokio::test]
async fn expired_head_cannot_steal_the_next_live_turn() {
    let s = Scheduler::new(vec![tenant("a"), tenant("b")], 2, 0, 10);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let work = |name: &'static str| {
        let tx = tx.clone();
        let gate = gate.clone();
        async move {
            tx.send(name).unwrap();
            gate.acquire().await.unwrap().forget();
        }
    };
    let first = enqueue(s.run("a", LONG, work("hold-a"))).await;
    let second = enqueue(s.run("b", LONG, work("hold-b"))).await;
    assert_eq!(rx.recv().await, Some("hold-a"));
    assert_eq!(rx.recv().await, Some("hold-b"));
    let a1 = enqueue(s.run("a", LONG, work("a1"))).await;
    let dead = enqueue(s.run("b", Duration::from_millis(1), work("expired"))).await;
    let a2 = enqueue(s.run("a", LONG, work("a2"))).await;
    let b1 = enqueue(s.run("b", LONG, work("b1"))).await;
    assert_eq!(dead.await, Err(QueueError::Expired));
    gate.add_permits(2);
    let starts = [rx.recv().await.unwrap(), rx.recv().await.unwrap()];
    assert_eq!(starts, ["a1", "b1"]);
    gate.add_permits(3);
    for outcome in [first.await, second.await, a1.await, a2.await, b1.await] {
        outcome.unwrap();
    }
    s.drain().await;
    assert_eq!(rx.recv().await, Some("a2"));
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn cancelled_waiter_releases_capacity_before_worker_finishes() {
    let s = Scheduler::new(vec![tenant("a"), tenant("b")], 1, 0, 1);
    let (release, wait) = tokio::sync::oneshot::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let busy = enqueue(s.run("a", LONG, async move {
        started.send(()).unwrap();
        wait.await.unwrap();
    }))
    .await;
    ready.await.unwrap();
    let dead = enqueue(s.run("b", LONG, async { panic!("cancelled work ran") })).await;
    assert_eq!(
        s.run("a", LONG, async {}).await,
        Err(QueueError::GlobalFull)
    );
    drop(dead);
    let live = enqueue(s.run("a", LONG, async { 42 })).await;
    release.send(()).unwrap();
    busy.await.unwrap();
    assert_eq!(live.await, Ok(42));
    s.drain().await;
}

#[tokio::test]
async fn deadline_is_enforced_even_when_caller_has_not_polled_its_timer() {
    let s = Scheduler::new(vec![tenant("a")], 1, 0, 2);
    // Keep the receiver alive but unpolled while the worker drains both jobs.
    let expired = enqueue(s.run("a", Duration::ZERO, async {
        panic!("deadline-expired work reached the provider")
    }))
    .await;
    let live = enqueue(s.run("a", LONG, async { 7 })).await;
    tokio::time::timeout(LONG, s.drain()).await.unwrap();
    assert_eq!(expired.await, Err(QueueError::Expired));
    assert_eq!(live.await, Ok(7));
}

#[tokio::test]
async fn weighted_fifo_ignores_expired_and_cancelled_entries() {
    let mut premium = tenant("a");
    premium.weight = 2;
    let s = Scheduler::new(vec![premium, tenant("b")], 1, 0, 20);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut requests = Vec::new();
    for (tenant, label) in [
        ("a", "a1"),
        ("b", "b1"),
        ("a", "dead"),
        ("a", "a2"),
        ("b", "cancel"),
        ("b", "b2"),
        ("a", "a3"),
        ("a", "a4"),
    ] {
        let tx = tx.clone();
        let limit = if label == "dead" {
            Duration::ZERO
        } else {
            LONG
        };
        let request = enqueue(s.run(tenant, limit, async move { tx.send(label).unwrap() })).await;
        if label != "cancel" {
            requests.push((label, request));
        }
    }
    tokio::time::timeout(LONG, s.drain()).await.unwrap();
    for (label, request) in requests {
        if label == "dead" {
            assert_eq!(request.await, Err(QueueError::Expired));
        } else {
            request.await.unwrap();
        }
    }
    let order: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
    assert_eq!(order, ["a1", "a2", "b1", "a3", "a4", "b2"]);
}

#[tokio::test]
async fn active_limit_and_reserved_pool_survive_queue_cancellation() {
    let mut limited = tenant("a");
    limited.max_active = 1;
    limited.queue_limit = 1;
    let mut reserved = tenant("b");
    reserved.reserved = true;
    let s = Scheduler::new(vec![limited, reserved], 2, 1, 1);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (ack, started) = tokio::sync::oneshot::channel();
    let active = enqueue(s.run("a", LONG, async move {
        ack.send(()).unwrap();
        rx.await.unwrap()
    }))
    .await;
    started.await.unwrap();
    let cancelled = enqueue(s.run("a", LONG, async { panic!("cancelled") })).await;
    assert_eq!(
        s.run("a", LONG, async {}).await,
        Err(QueueError::TenantFull)
    );
    drop(cancelled);
    let next = enqueue(s.run("a", LONG, async { 9 })).await;
    assert_eq!(s.run("b", LONG, async { 4 }).await, Ok(4));
    // The second shared worker cannot bypass A's max_active, even after a cancellation.
    assert_eq!(
        s.run("a", LONG, async {}).await,
        Err(QueueError::TenantFull)
    );
    drop(active);
    tx.send(())
        .expect("an already started job survives client disconnect");
    assert_eq!(next.await, Ok(9));
    tokio::time::timeout(LONG, s.drain()).await.unwrap();
}

#[tokio::test]
async fn drain_is_woken_when_only_stale_work_remains() {
    let s = Scheduler::new(vec![tenant("a")], 1, 0, 1);
    let abandoned = enqueue(s.run("a", Duration::ZERO, async {
        panic!("must not dispatch after deadline")
    }))
    .await;
    tokio::time::timeout(LONG, s.drain()).await.unwrap();
    assert_eq!(abandoned.await, Err(QueueError::Expired));
    assert_eq!(s.run("a", LONG, async { 1 }).await, Ok(1));
}

#[tokio::test]
async fn saturated_worker_rejects_before_queueing_then_recovers() {
    check_saturated_worker(true, QueueError::PredictedTimeout).await;
    check_saturated_worker(false, QueueError::Expired).await;
}

async fn check_saturated_worker(adaptive: bool, expected: QueueError) {
    let s = Scheduler::with_admission(vec![tenant("a")], 1, 0, 1, adaptive);
    // Warm the estimator with slow service. No work may be rejected while idle.
    for _ in 0..8 {
        s.run("a", LONG, tokio::time::sleep(Duration::from_millis(45)))
            .await
            .unwrap();
    }
    let (release, wait) = tokio::sync::oneshot::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let busy = enqueue(s.run("a", LONG, async move {
        started.send(()).unwrap();
        wait.await.unwrap();
    }))
    .await;
    ready.await.unwrap();
    let outcome = s
        .run("a", Duration::from_millis(5), async {
            panic!("shed request must never run");
        })
        .await;
    assert_eq!(outcome, Err(expected));
    let waiting = enqueue(s.run("a", LONG, async { 7 })).await;
    release.send(()).unwrap();
    busy.await.unwrap();
    assert_eq!(waiting.await, Ok(7));
    s.drain().await;
    assert_eq!(s.run("a", LONG, async { 9 }).await, Ok(9));
}

#[tokio::test]
async fn noisy_tenant_cannot_close_the_queue_to_a_quiet_peer() {
    let mut peer = tenant("reserved");
    peer.reserved = true;
    let s = Scheduler::new(vec![tenant("a"), tenant("b"), peer], 1, 1, 2);
    for _ in 0..8 {
        s.run("a", LONG, tokio::time::sleep(Duration::from_millis(50)))
            .await
            .unwrap();
    }
    let (release, wait) = tokio::sync::oneshot::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let busy = enqueue(s.run("a", LONG, async move {
        started.send(()).unwrap();
        wait.await.unwrap();
    }))
    .await;
    ready.await.unwrap();
    let short = Duration::from_millis(5);
    assert_eq!(
        s.run("a", short, async {}).await,
        Err(QueueError::PredictedTimeout)
    );
    // B must be able to join, despite the full pool's learned service time.
    let quiet = enqueue(s.run("b", short, async {})).await;
    assert_eq!(s.run("reserved", LONG, async { 3 }).await, Ok(3));
    assert_eq!(quiet.await, Err(QueueError::Expired));
    release.send(()).unwrap();
    busy.await.unwrap();
    tokio::time::timeout(LONG, s.drain()).await.unwrap();
}

#[tokio::test]
async fn idle_peer_wakes_for_staggered_arrivals_while_first_worker_is_busy() {
    let s = Scheduler::with_admission(vec![tenant("a"), tenant("b")], 2, 0, 2, false);
    tokio::task::yield_now().await;
    for _ in 0..4 {
        let (release, wait) = tokio::sync::oneshot::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let busy = enqueue(s.run("a", LONG, async move {
            started.send(()).unwrap();
            let _ = wait.await;
        }))
        .await;
        ready.await.unwrap();
        tokio::task::yield_now().await;
        let peer = s.run("b", Duration::from_millis(150), async { 42 }).await;
        release.send(()).unwrap();
        busy.await.unwrap();
        assert_eq!(peer, Ok(42));
        s.drain().await;
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn full_noisy_queue_cannot_block_the_other_tenants_worker() {
    use rust_inference_gateway::config::Routing;
    let route: Routing =
        serde_json::from_str(include_str!("../fixtures/two-tenant-isolation.json")).unwrap();
    route.validate().unwrap();
    assert_eq!((route.shared_workers, route.reserved_workers), (2, 0));
    for (noisy, quiet) in [("a", "b"), ("b", "a")] {
        assert!(route.tenants[noisy].queue_limit < route.shared_queue);
        for protected in [false, true] {
            let mut tenants = route.capacity();
            if !protected {
                for tenant in &mut tenants {
                    tenant.max_active = 8;
                }
            }
            let s = Scheduler::new(tenants, route.shared_workers, 0, route.shared_queue);
            let gate = Arc::new(Semaphore::new(0));
            let (tx, mut rx) = mpsc::unbounded_channel();
            let mut active = Vec::new();
            let slots = if protected { 1 } else { 2 };
            for _ in 0..slots {
                let gate = gate.clone();
                let tx = tx.clone();
                active.push(
                    enqueue(s.run(noisy, LONG, async move {
                        tx.send(()).unwrap();
                        gate.acquire().await.unwrap().forget();
                    }))
                    .await,
                );
                tokio::time::timeout(LONG, rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
            }
            let mut backlog = Vec::new();
            for _ in 0..route.tenants[noisy].queue_limit {
                backlog.push(enqueue(s.run(noisy, LONG, async {})).await);
            }
            assert_eq!(
                s.run(noisy, LONG, async {}).await,
                Err(QueueError::TenantFull)
            );
            // No noisy job is released until after the quiet request returns.
            let answer = s.run(quiet, Duration::from_millis(150), async { 42 }).await;
            assert_eq!(
                answer,
                if protected {
                    Ok(42)
                } else {
                    Err(QueueError::Expired)
                }
            );
            drop(backlog);
            gate.add_permits(slots);
            for job in active {
                job.await.unwrap();
            }
            tokio::time::timeout(LONG, s.drain()).await.unwrap();
        }
    }
}
