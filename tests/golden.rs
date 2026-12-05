//! Pins the trace hash of a fixed scenario to catch accidental scheduling or
//! RNG consumption drift.

use std::time::Duration;

use clockwork::{Sim, rng, spawn, time, trace, yield_now};

fn golden_scenario(seed: u64) -> u64 {
    let mut sim = Sim::new(seed);
    sim.block_on(async {
        let a = spawn(async {
            let d = rng::with_rng(|r| r.range(1..10));
            time::sleep(Duration::from_millis(d)).await;
            trace::record("a-woke");
            yield_now().await;
            10u64
        });
        let b = spawn(async {
            let mut r = rng::fork_rng("golden-b");
            let d = r.range(1..10);
            time::sleep(Duration::from_millis(d)).await;
            trace::record("b-woke");
            20u64
        });
        let sum = a.await.expect("a") + b.await.expect("b");
        trace::record(&format!("sum={sum}"));
    })
    .expect("golden scenario finishes");
    sim.trace_hash()
}

#[test]
fn golden_trace_hash_is_pinned() {
    // Update this constant only when changing scheduling or RNG consumption intentionally.
    const EXPECTED_HASH: u64 = 0xd401_fdc0_83fc_6192;
    let actual = golden_scenario(0x5eed_cafe);
    assert_eq!(
        actual, EXPECTED_HASH,
        "golden trace hash changed: actual={actual:#018x}"
    );
}
