//! Integration tests for deterministic replay, seed sweeping, and race finding.

use std::cell::Cell;
use std::panic::{self, AssertUnwindSafe};
use std::rc::Rc;
use std::time::Duration;

use clockwork::harness::{check_determinism, check_seeds};
use clockwork::{Config, Sim, rng, spawn, sync::mpsc, time, trace, yield_now};

fn workload(sim: &mut Sim) {
    sim.block_on(async {
        let (tx, mut rx) = mpsc::unbounded();
        let mut handles = Vec::new();
        for worker in 0..4u64 {
            let tx = tx.clone();
            handles.push(spawn(async move {
                let mut local_rng = rng::fork_rng(&format!("worker-{worker}"));
                for step in 0..5u64 {
                    let delay = local_rng.range(1..20);
                    time::sleep(Duration::from_millis(delay)).await;
                    let shared_draw = rng::with_rng(|r| r.below(100));
                    trace::record(&format!("w{worker}-s{step}-d{shared_draw}"));
                    let _ = tx.send((worker, step, shared_draw));
                    yield_now().await;
                }
            }));
        }
        drop(tx);

        let mut received = 0usize;
        while let Some((w, s, d)) = rx.recv().await {
            trace::record(&format!("recv-{w}-{s}-{d}"));
            received += 1;
        }
        assert_eq!(received, 20);
        for h in handles {
            h.await.expect("worker finished");
        }
    })
    .expect("workload completes");
}

#[test]
fn seed_sweep_is_deterministic_per_seed() {
    let count = check_seeds(0..50, |seed| {
        check_determinism(Config::new(seed), workload);
    });
    assert!(count >= 1);
}

#[test]
fn check_determinism_detects_nondeterminism_and_reports_divergence() {
    let run_counter = Cell::new(0u64);
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        check_determinism(Config::new(77), |sim| {
            let n = run_counter.get();
            run_counter.set(n + 1);
            sim.block_on(async move {
                trace::record(&format!("run={n}"));
            })
            .expect("completes");
        });
    }));

    let err = result.expect_err("must detect divergence");
    let msg = err
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| err.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(
        msg.contains("nondeterminism detected") && msg.contains("event #2"),
        "unexpected panic message: {msg}"
    );
}

#[test]
fn planted_race_reproduces_from_pinned_seed() {
    fn run(seed: u64) -> (u64, u64) {
        let mut sim = Sim::new(seed);
        let balance = Rc::new(Cell::new(0u64));
        sim.block_on({
            let balance = Rc::clone(&balance);
            async move {
                let mut handles = Vec::new();
                for _ in 0..5 {
                    let balance = Rc::clone(&balance);
                    handles.push(spawn(async move {
                        let jitter = rng::with_rng(|r| r.range(0..5));
                        time::sleep(Duration::from_millis(jitter)).await;
                        let seen = balance.get();
                        yield_now().await;
                        balance.set(seen + 1);
                    }));
                }
                for h in handles {
                    h.await.expect("worker finished");
                }
            }
        })
        .expect("completes");
        (balance.get(), sim.trace_hash())
    }

    // Seed 0x0 reliably triggers a lost update (final balance 3 instead of 5)
    // and replays with the exact same trace hash every time.
    let (first_val, first_hash) = run(0x0);
    let (second_val, second_hash) = run(0x0);
    assert_eq!(first_val, 3);
    assert_eq!(second_val, 3);
    assert_eq!(first_hash, second_hash);
}
