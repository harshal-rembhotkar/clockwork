# clockwork

[![CI](https://github.com/harshal-rembhotkar/clockwork/actions/workflows/ci.yml/badge.svg)](https://github.com/harshal-rembhotkar/clockwork/actions/workflows/ci.yml)
![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-orange.svg)
![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)

A zero-dependency deterministic simulation testing (DST) framework for Rust.

`clockwork` executes an entire distributed system—async tasks, timers, packet-switched
networks, sector-addressed disks, node crashes, and skewed clocks—inside a single OS
thread driven by a seeded PRNG and an event-driven virtual clock.

**One `u64` seed produces one exact execution, replayed bit-for-bit across runs.**

## Architecture

Every source of nondeterminism is replaced with a deterministic, seeded primitive:

| Subsystem | Module | Capabilities |
|---|---|---|
| **Executor & Clock** | `runtime`, `task`, `time` | Single-threaded `!Send` async runtime, event-driven nanosecond `Instant`, randomized ready-queue scheduling, deadlock / resumable step-limit / time-limit guards |
| **Seeded PRNG** | `rng` | Custom `SplitMix64` + `xoshiro256**` pinned to reference vectors; isolated per-subsystem streams (`scheduler`, `user`, `net`, `disk`, `buggify`, `swarm`) |
| **Simulated Network** | `net` | Typed message passing (`Endpoint<M>`), normal & tail latency distributions, drop, duplicate, reordering vs. per-link FIFO, explicit & scheduled partitions, per-node inbox generations |
| **Simulated Disk** | `disk` | Sparse sector image + volatile write cache, op & `fsync` latency, `fsync` failures, torn writes (shuffled prefix + partial-sector byte tears), read errors, latent bit flips |
| **Nodes & Faults** | `node`, `buggify` | `Cluster` lifecycle (`start`, `kill`, `restart`), automatic task node-tagging, per-node `ClockSkew` (offset + ppm drift), `buggify!()` fault points with coverage reporting |
| **Verification Harness** | `harness`, `linearizability` | Env-driven seed sweeps, per-seed `SwarmProfile`, register/KV `History` + bounded linearizability checker, post-heal `liveness_phase` |
| **Tooling & Reference KV** | `kv`, `shrink`, `trace`, `clockwork-trace` | Replicated primary-backup KV with feature-flagged fault injection, FNV-1a trace hashing, trace dump/diff CLI, delta-debugging + step-budget failure shrinker |

## Determinism Guarantees

- **Zero dependencies** — no hidden thread pools, OS RNG calls, or upstream PRNG drift.
- **`unsafe_code = "forbid"`** crate-wide.
- **Compile-time lint guards** ([clippy.toml](clippy.toml)) disallow `std::time::Instant`, `SystemTime`, `std::thread::{spawn, scope, sleep}`, `HashMap`, `HashSet`, and `RandomState`.
- **Golden trace pinning** ([tests/golden.rs](tests/golden.rs)) fails CI if scheduling or RNG consumption shifts unintentionally.

## Quick Start

### Deterministic tasks, virtual timers, and seed sweeps

```rust
use std::time::Duration;
use clockwork::{Config, Sim, harness, rng, spawn, time};

harness::check_seeds(0..100, |seed| {
    harness::check_determinism(Config::new(seed), |sim| {
        sim.block_on(async {
            let start = time::now();
            let a = spawn(async {
                let d = rng::with_rng(|r| r.range(1..20));
                time::sleep(Duration::from_millis(d)).await;
                1u64
            });
            let b = spawn(async {
                time::sleep(Duration::from_millis(25)).await;
                2u64
            });
            assert_eq!(a.await.unwrap() + b.await.unwrap(), 3);
            assert!(time::now() - start >= Duration::from_millis(25));
        })
        .unwrap();
    });
});
```

### Simulated network, disk faults, and node crashes

```rust
use std::time::Duration;
use clockwork::disk::DiskConfig;
use clockwork::net::{NetConfig, NodeId};
use clockwork::node::{Cluster, NodeConfig};
use clockwork::{Sim, time};

let mut sim = Sim::new(42);
sim.block_on(async {
    let net_cfg = NetConfig::new()
        .latency(Duration::from_millis(1), Duration::from_millis(20))
        .drop_probability(0.1)
        .duplicate_probability(0.1);
    let disk_cfg = DiskConfig::new()
        .geometry(64, 128)
        .torn_write_probability(0.5)
        .fsync_fail_probability(0.1);

    let cluster = Cluster::<u64>::new(net_cfg);
    let n0 = cluster.add_node(NodeId::new(0), NodeConfig::new().disk(disk_cfg));
    cluster.start(n0, |ctx| async move {
        let _ = ctx.disk().write_sector(0, &[0xAB; 64]).await;
        let _ = ctx.disk().fsync().await;
    });

    time::sleep(Duration::from_millis(10)).await;
    cluster.kill(n0); // aborts tasks, unregisters endpoint, crashes disk
})
.unwrap();
```

## Environment Variables

| Variable | Format | Effect |
|---|---|---|
| `CLOCKWORK_SEED` | decimal or `0x`-hex (e.g. `0x2a`) | Pins `check_seeds`, `sweep_seeds`, and `seeds_from_env` to replay a single seed |
| `CLOCKWORK_SEEDS` | `u64` | Number of seeds returned by `seeds_from_env` |
| `CLOCKWORK_SEED_START` | decimal or `0x`-hex | Starting seed for `seeds_from_env` (default `0`) |

## Development & Verification

```sh
# Run the full test suite (unit, integration, golden trace, and doctests)
cargo test

# Enforce formatting and determinism clippy guards
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings

# Generate rustdoc API documentation (with warnings denied)
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --open

# Find a concurrency bug via seed sweep, then replay the exact failing seed
cargo run --example lost_update
CLOCKWORK_SEED=0x0 cargo run --example lost_update

# Verify planted faults in the reference replicated KV are caught by linearizability checks
cargo test --features bug-ack-before-fsync --test kv
cargo test --features bug-stale-read --test kv

# Diff two dumped execution traces
cargo run --bin clockwork-trace -- diff trace_a.log trace_b.log

# Measure deterministic simulation throughput
time cargo run --release --example bench
```

## Changelog

See [CHANGELOG.md](CHANGELOG.md) for release history.

## License

Dual-licensed under either of:

- [MIT License](LICENSE-MIT)
- [Apache License, Version 2.0](LICENSE-APACHE)

at your option.
