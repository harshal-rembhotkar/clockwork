//! Demonstrates finding a concurrency race by sweeping seeds, then replaying
//! the failing seed deterministically.
//!
//! Run with:
//!     cargo run --example lost_update
//!
//! Or replay one seed directly:
//!     CLOCKWORK_SEED=0x0 cargo run --example lost_update

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use clockwork::{Sim, harness, rng, spawn, time, yield_now};

fn run_counter_scenario(seed: u64) -> Result<(), (u64, u64)> {
    let mut sim = Sim::new(seed);
    let balance = Rc::new(Cell::new(0u64));
    let expected = 5u64;

    sim.block_on({
        let balance = Rc::clone(&balance);
        async move {
            let mut handles = Vec::new();
            for _ in 0..expected {
                let balance = Rc::clone(&balance);
                handles.push(spawn(async move {
                    let jitter = rng::with_rng(|r| r.range(0..5));
                    time::sleep(Duration::from_millis(jitter)).await;

                    // Deliberate read-modify-write across a yield point:
                    // if another task reads before we write back, an update is lost.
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
    .expect("simulation completed");

    let actual = balance.get();
    if actual == expected {
        Ok(())
    } else {
        Err((actual, expected))
    }
}

#[allow(clippy::print_stdout)]
fn main() {
    if let Some(seed) = harness::seed_from_env() {
        match run_counter_scenario(seed) {
            Ok(()) => println!("seed {seed:#x}: passed (no lost update on this interleaving)"),
            Err((actual, expected)) => {
                println!("seed {seed:#x}: LOST UPDATE (actual={actual}, expected={expected})");
            }
        }
        return;
    }

    for seed in 0..1000 {
        if let Err((actual, expected)) = run_counter_scenario(seed) {
            println!(
                "found lost update on seed {seed:#x} (actual={actual}, expected={expected}); \
                 replay with CLOCKWORK_SEED={seed:#x} cargo run --example lost_update"
            );
            return;
        }
    }
    unreachable!("race must reproduce within 1000 seeds");
}
