//! Deterministic throughput benchmark for `clockwork` (milestone 7).
//!
//! Measures simulated poll throughput without touching wall-clock time inside
//! the binary. Run with:
//!     time cargo run --release --example bench

use std::time::Duration;

use clockwork::{Config, Sim, spawn, sync::mpsc, time, yield_now};

#[allow(clippy::print_stdout)]
fn main() {
    let mut sim = Sim::with_config(Config::new(0xbe4c_0001).max_steps(None).max_time(None));
    sim.block_on(async {
        let (tx, mut rx) = mpsc::unbounded();
        let workers = 8u64;
        let iters = 5_000u64;
        let mut handles = Vec::new();
        for w in 0..workers {
            let tx = tx.clone();
            handles.push(spawn(async move {
                for i in 0..iters {
                    if i.is_multiple_of(50) {
                        time::sleep(Duration::from_micros(100)).await;
                    } else {
                        yield_now().await;
                    }
                    let _ = tx.send((w, i));
                }
            }));
        }
        drop(tx);
        let mut count = 0u64;
        while rx.recv().await.is_some() {
            count += 1;
        }
        assert_eq!(count, workers * iters);
        for h in handles {
            h.await.expect("worker finished");
        }
    })
    .expect("benchmark finishes");

    println!(
        "clockwork bench: steps={} virtual_time={} trace_hash={:#018x}",
        sim.steps(),
        sim.now(),
        sim.trace_hash()
    );
}
