//! Integration tests for the virtual clock, timers, sleep, and timeout.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use clockwork::{Sim, spawn, time};

#[test]
fn virtual_clock_jumps_to_earliest_timer() {
    let mut sim = Sim::new(1);
    let elapsed = sim
        .block_on(async {
            let start = time::now();
            assert_eq!(start, time::Instant::ZERO);
            time::sleep(Duration::from_secs(3600)).await;
            time::now() - start
        })
        .expect("sim finishes");

    assert_eq!(elapsed, Duration::from_secs(3600));
    assert_eq!(sim.now(), time::Instant::from_nanos(3_600_000_000_000));
}

#[test]
fn sleep_until_past_completes_immediately() {
    let mut sim = Sim::new(2);
    sim.block_on(async {
        time::sleep(Duration::from_secs(5)).await;
        let before = time::now();
        time::sleep_until(time::Instant::from_nanos(100)).await;
        assert_eq!(time::now(), before);
    })
    .expect("sim finishes");
}

#[test]
fn cancelled_sleep_never_advances_clock() {
    let mut sim = Sim::new(3);
    sim.block_on(async {
        let sleep_fut = time::sleep(Duration::from_secs(999));
        assert_eq!(
            sleep_fut.deadline(),
            time::Instant::from_nanos(999_000_000_000)
        );
        assert!(!sleep_fut.is_elapsed());
        // Pin and poll once so timer registers, then drop.
        let mut boxed = Box::pin(sleep_fut);
        let _ = std::future::poll_fn(|cx| {
            let _ = boxed.as_mut().poll(cx);
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(clockwork::Handle::current().pending_timers(), 1);
        drop(boxed);
        assert_eq!(clockwork::Handle::current().pending_timers(), 0);

        // Now sleep 1s; clock must stop at 1s, not jump to 999s.
        time::sleep(Duration::from_secs(1)).await;
        assert_eq!(time::now().since_start(), Duration::from_secs(1));
    })
    .expect("sim finishes");
}

#[test]
fn timeout_succeeds_and_elapses() {
    let mut sim = Sim::new(4);
    sim.block_on(async {
        let ok = time::timeout(Duration::from_millis(50), async {
            time::sleep(Duration::from_millis(10)).await;
            "done"
        })
        .await;
        assert_eq!(ok, Ok("done"));
        assert_eq!(time::now().since_start(), Duration::from_millis(10));

        let err = time::timeout(Duration::from_millis(20), async {
            time::sleep(Duration::from_millis(100)).await;
            "late"
        })
        .await
        .expect_err("must elapse");
        assert_eq!(err.deadline(), time::Instant::from_nanos(30_000_000));
        assert_eq!(time::now().since_start(), Duration::from_millis(30));

        // If future is immediately ready at timeout 0, future wins.
        let zero_ok = time::timeout(Duration::ZERO, async { 7 }).await;
        assert_eq!(zero_ok, Ok(7));
    })
    .expect("sim finishes");
}

#[test]
fn timeout_at_uses_absolute_deadline() {
    let mut sim = Sim::new(5);
    sim.block_on(async {
        time::sleep(Duration::from_millis(10)).await;
        let deadline = time::Instant::from_nanos(25_000_000);
        let err = time::timeout_at(deadline, time::sleep(Duration::from_millis(50)))
            .await
            .expect_err("must elapse at 25ms");
        assert_eq!(err.deadline(), deadline);
        assert_eq!(time::now(), deadline);
    })
    .expect("sim finishes");
}

#[test]
fn equal_deadline_timers_fire_in_fifo_when_configured() {
    let mut sim =
        Sim::with_config(clockwork::Config::new(0).scheduling(clockwork::Scheduling::Fifo));
    let log = sim
        .block_on(async {
            let log = Rc::new(RefCell::new(Vec::new()));
            let mut handles = Vec::new();
            for i in 0..4 {
                let log = Rc::clone(&log);
                handles.push(spawn(async move {
                    time::sleep(Duration::from_millis(10)).await;
                    log.borrow_mut().push(i);
                }));
            }
            for h in handles {
                let _ = h.await;
            }
            let res = log.borrow().clone();
            drop(log);
            res
        })
        .expect("sim finishes");

    assert_eq!(log, vec![0, 1, 2, 3]);
}
