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

fn elastic_pair() -> Vec<TenantCapacity> {
    let mut tenants = vec![tenant("a"), tenant("b")];
    for t in &mut tenants {
        t.max_active = 2;
    }
    tenants
}

#[test]
fn elastic_rejects_incompatible_hard_limits_and_reserved_workers() {
    assert!(Scheduler::elastic(elastic_pair(), 10, true).is_err());
    for change in 0..5 {
        let mut tenants = elastic_pair();
        match change {
            0 => tenants[0].max_active = 1,
            1 => tenants[1].reserved = true,
            2 => tenants[1].weight = 2,
            3 => tenants[0].tenant = "b".into(),
            _ => tenants.push(tenant("c")),
        }
        assert!(Scheduler::elastic(tenants, 20, true).is_err());
    }
}

#[tokio::test]
async fn returning_peer_reclaims_next_worker_without_preempting_a_borrowed_job() {
    let scheduler = Scheduler::elastic(elastic_pair(), 20, true).unwrap();
    // Exercise the real inactivity threshold. Work is synchronized with
    // explicit acknowledgments so the test doesn't guess when a job started.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let blocked = |name: &'static str| {
        let gate = gate.clone();
        let tx = tx.clone();
        async move {
            tx.send(name).unwrap();
            gate.acquire().await.unwrap().forget();
        }
    };
    let a1 = enqueue(scheduler.run("a", LONG, blocked("a1"))).await;
    let a2 = enqueue(scheduler.run("a", LONG, blocked("a2"))).await;
    for expected in ["a1", "a2"] {
        assert_eq!(
            tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
            Some(expected)
        );
    }
    // An unexpected return can expire while both jobs are in progress.
    assert_eq!(
        scheduler
            .run("b", Duration::from_millis(5), blocked("expired"))
            .await,
        Err(QueueError::Expired)
    );
    let a3 = enqueue(scheduler.run("a", LONG, blocked("a3"))).await;
    let b = enqueue(scheduler.run("b", LONG, blocked("b"))).await;
    assert!(rx.try_recv().is_err());
    gate.add_permits(1);
    assert_eq!(
        tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
        Some("b")
    );
    gate.add_permits(3);
    for job in [a1, a2, a3, b] {
        job.await.unwrap();
    }
    assert_eq!(rx.recv().await, Some("a3"));
    tokio::time::timeout(LONG, scheduler.drain()).await.unwrap();
}

#[tokio::test]
async fn cold_borrower_yields_even_if_it_queued_first() {
    let scheduler = Scheduler::elastic(elastic_pair(), 20, false).unwrap();
    let (release, wait) = tokio::sync::oneshot::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let held = enqueue(scheduler.run("b", LONG, async move {
        started.send(()).unwrap();
        wait.await.unwrap();
    }))
    .await;
    ready.await.unwrap();
    let extra = enqueue(scheduler.run("b", LONG, async { panic!("must not borrow yet") })).await;
    assert_eq!(scheduler.run("a", LONG, async { 42 }).await, Ok(42));
    drop(extra);
    release.send(()).unwrap();
    held.await.unwrap();
    scheduler.drain().await;
}

fn tier_fixture(n: usize) -> rust_inference_gateway::config::Routing {
    let json = match n {
        5 => include_str!("../fixtures/weighted-5.json"),
        10 => include_str!("../fixtures/weighted-10.json"),
        _ => unreachable!(),
    };
    let route: rust_inference_gateway::config::Routing = serde_json::from_str(json).unwrap();
    route.validate().unwrap();
    assert!(route.elastic_borrowing);
    route
}

#[test]
fn weighted_rejects_overcommitted_or_incompatible_layouts() {
    let route = tier_fixture(5);
    for case in 0..6 {
        let mut tenants = route.capacity();
        let mut workers = route.shared_workers;
        let mut queue = route.shared_queue;
        match case {
            0 => workers -= 1,
            1 => queue -= 1,
            2 => tenants[4].max_active = 2,
            3 => tenants[0].reserved = true,
            4 => tenants[0].weight = 0,
            _ => tenants[0].tenant = tenants[1].tenant.clone(),
        }
        assert!(Scheduler::weighted_elastic(tenants, workers, queue, true).is_err());
    }
}

#[tokio::test]
async fn saturated_tiers_receive_exact_weighted_concurrency_in_both_orders() {
    for n in [5, 10] {
        for reverse in [false, true] {
            let route = tier_fixture(n);
            let s = Scheduler::weighted_elastic(
                route.capacity(),
                route.shared_workers,
                route.shared_queue,
                true,
            )
            .unwrap();
            let (tx, mut rx) = mpsc::unbounded_channel();
            let gate = Arc::new(Semaphore::new(0));
            let names = route.tenants.keys().collect::<Vec<_>>();
            let mut jobs = vec![];
            for j in 0..n {
                let i = if reverse { n - 1 - j } else { j };
                for _ in 0..6 {
                    let tx = tx.clone();
                    let gate = gate.clone();
                    jobs.push(
                        enqueue(s.run(names[i], LONG, async move {
                            tx.send(i).unwrap();
                            gate.acquire().await.unwrap().forget();
                        }))
                        .await,
                    );
                }
            }
            let mut counts = vec![0; n];
            for _ in 0..route.shared_workers {
                let i = tokio::time::timeout(LONG, rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                counts[i] += 1;
            }
            let expected = route
                .tenants
                .values()
                .map(|t| usize::from(t.weight))
                .collect::<Vec<_>>();
            assert_eq!(counts, expected);
            assert!(rx.try_recv().is_err());
            gate.add_permits(jobs.len());
            for job in jobs {
                job.await.unwrap();
            }
            tokio::time::timeout(LONG, s.drain()).await.unwrap();
        }
    }
}

#[tokio::test]
async fn full_borrower_preserves_every_first_slot_then_yields_to_returning_enterprise() {
    for n in [5, 10] {
        let route = tier_fixture(n);
        let s = Scheduler::weighted_elastic(
            route.capacity(),
            route.shared_workers,
            route.shared_queue,
            true,
        )
        .unwrap();
        let names = route.tenants.keys().collect::<Vec<_>>();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let work = |i: usize| {
            let gate = gate.clone();
            let tx = tx.clone();
            async move {
                tx.send(i).unwrap();
                gate.acquire().await.unwrap().forget();
            }
        };
        let mut jobs = vec![];
        for _ in 0..12 {
            jobs.push(enqueue(s.run(names[0], LONG, work(0))).await);
        }
        for _ in 0..=route.shared_workers - n {
            assert_eq!(
                tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
                Some(0)
            );
        }
        assert!(rx.try_recv().is_err());
        for (i, name) in names.iter().enumerate().skip(1) {
            jobs.push(enqueue(s.run(name, LONG, work(i))).await);
            assert_eq!(
                tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
                Some(i)
            );
        }
        let stale = enqueue(s.run(names[4], Duration::ZERO, work(999))).await;
        let cancelled = enqueue(s.run(names[4], LONG, work(998))).await;
        drop(cancelled);
        jobs.push(enqueue(s.run(names[4], LONG, work(4))).await);
        // FIFO semaphore release finishes a borrowed Basic job first.
        gate.add_permits(1);
        assert_eq!(
            tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
            Some(4)
        );
        assert_eq!(stale.await, Err(QueueError::Expired));
        gate.add_permits(jobs.len());
        for job in jobs {
            job.await.unwrap();
        }
        tokio::time::timeout(LONG, s.drain()).await.unwrap();
        while let Ok(i) = rx.try_recv() {
            assert!(i < n);
        }
    }
}

#[tokio::test]
async fn a_fresh_burst_gets_a_loan_before_a_repeat_borrower() {
    // Three first slots, one extra. The third tenant (weight two) is idle.
    // A just used the loan and queued first. B has only used its first slot.
    let mut premium = tenant("premium");
    premium.weight = 2;
    let s =
        Scheduler::weighted_elastic(vec![tenant("a"), tenant("b"), premium], 4, 30, true).unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let block = Arc::new(Semaphore::new(0));
    let work = |label: &'static str| {
        let tx = tx.clone();
        let gate = block.clone();
        async move {
            tx.send(label).unwrap();
            gate.acquire().await.unwrap().forget();
        }
    };
    let mut jobs = Vec::new();
    for (name, label) in [("a", "first-a"), ("a", "loan-a"), ("b", "first-b")] {
        jobs.push(enqueue(s.run(name, LONG, work(label))).await);
        assert_eq!(
            tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
            Some(label)
        );
    }
    jobs.push(enqueue(s.run("a", LONG, work("repeat-a"))).await);
    jobs.push(enqueue(s.run("b", LONG, work("loan-b"))).await);
    block.add_permits(1);
    assert_eq!(
        tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
        Some("loan-b")
    );
    block.add_permits(jobs.len());
    for job in jobs {
        job.await.unwrap();
    }
    tokio::time::timeout(LONG, s.drain()).await.unwrap();
}

#[tokio::test]
async fn tier_share_does_not_count_as_equal_borrowing_pressure() {
    let mut pro = tenant("pro");
    pro.weight = 2;
    let mut idle = tenant("idle");
    idle.weight = 2;
    let s = Scheduler::weighted_elastic(vec![tenant("basic"), pro, idle], 5, 30, true).unwrap();

    // Two extra slots. Pro is using its second slot and Basic holds the
    // last loan. On release both will be exactly at their tier shares.
    for name in ["pro", "pro", "basic"] {
        s.run(name, LONG, async {}).await.unwrap();
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let block = Arc::new(Semaphore::new(0));
    let job = |label| {
        let tx = tx.clone();
        let gate = block.clone();
        async move {
            tx.send(label).unwrap();
            gate.acquire().await.unwrap().forget();
        }
    };
    let mut jobs = Vec::new();
    for (name, label) in [
        ("basic", "b1"),
        ("pro", "p1"),
        ("pro", "p2"),
        ("basic", "b2"),
    ] {
        jobs.push(enqueue(s.run(name, LONG, job(label))).await);
        assert_eq!(
            tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
            Some(label)
        );
    }
    jobs.push(enqueue(s.run("basic", LONG, job("repeat"))).await);
    jobs.push(enqueue(s.run("pro", LONG, job("new"))).await);
    // Basic has three recent starts, Pro four. Raw counts favor Basic
    // even though Pro received less service relative to its tier.
    block.add_permits(1);
    assert_eq!(
        tokio::time::timeout(LONG, rx.recv()).await.unwrap(),
        Some("new")
    );
    block.add_permits(jobs.len());
    for task in jobs {
        task.await.unwrap();
    }
    tokio::time::timeout(LONG, s.drain()).await.unwrap();
}
