# clockwork

A zero-dependency deterministic simulation testing (DST) framework for Rust.

`clockwork` executes an entire distributed system—async tasks, timers, packet-switched
networks, sector-addressed disks, node crashes, and skewed clocks—inside a single OS
thread driven by a seeded PRNG and an event-driven virtual clock.

**One `u64` seed produces one exact execution, replayed bit-for-bit across runs.**

## Why `clockwork`

Testing distributed systems with real sockets, real disks, and wall-clock sleeps is slow
and non-reproducible: when a rare race or partition bug fails in CI, you cannot reliably
step back into the exact interleaving that triggered it.

`clockwork` replaces every source of nondeterminism with controlled, seeded primitives:

| Subsystem | Module | Capabilities |
|---|---|---|
| **Executor & Clock** | `runtime`, `task`, `time` | Single-threaded `!Send` async runtime, event-driven nanosecond `Instant`, randomized ready-queue scheduling, deadlock / step-limit / time-limit guards |
| **Seeded PRNG** | `rng` | Custom `SplitMix64` + `xoshiro256**` pinned to reference vectors; isolated per-subsystem streams (`scheduler`, `user`, `net`, `disk`, `buggify`, `swarm`) |
| **Simulated Network** | `net` | Typed message passing (`Endpoint<M>`), normal & tail latency distributions, drop, duplicate, reordering vs. per-link FIFO, explicit & scheduled partitions |
| **Simulated Disk** | `disk` | Sparse sector image + volatile write cache, op & `fsync` latency, `fsync` failures, torn writes (shuffled prefix + partial-sector byte tears), read errors, latent bit flips |
| **Nodes & Faults** | `node`, `buggify` | `Cluster` lifecycle (`start`, `kill`, `restart`), automatic task node-tagging, inbox generations, per-node `ClockSkew` (offset + ppm drift), `buggify!()` fault points with coverage reporting |
| **Verification Harness** | `harness`, `linearizability` | Seed sweeps (`CLOCKWORK_SEED`, `CLOCKWORK_SEEDS`, `CLOCKWORK_SEED_START`), per-seed `SwarmProfile`, register/KV `History` + linearizability checker, post-heal `liveness_phase` |
| **Reference System & Tooling** | `kv`, `shrink`, `trace`, `clockwork-trace` | Replicated primary-backup KV with feature-flagged planted bugs, FNV-1a trace hashing, trace dump/diff CLI, delta-debugging + step-budget failure shrinker |

## Determinism Guarantees

- **Zero runtime or dev dependencies** — no hidden thread pools, OS RNG calls, or upstream PRNG drift.
- **`unsafe_code = "forbid"`** crate-wide.
- **Compile-time lint guards** ([clippy.toml](clippy.toml)) disallow `std::time::Instant`, `SystemTime`, `std::thread::{spawn, scope, sleep}`, `HashMap`, `HashSet`, and `RandomState`.
- **Golden trace pinning** ([tests/golden.rs](tests/golden.rs)) fails CI if scheduling or RNG consumption shifts unintentionally.

## Example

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

## Usage & Commands

```sh
# Run the full test suite (unit, integration, golden trace, and doctests)
cargo test

# Enforce formatting and determinism clippy guards
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings

# Find a concurrency bug via seed sweep, then replay the exact failing seed
cargo run --example lost_update
CLOCKWORK_SEED=0x0 cargo run --example lost_update

# Verify planted bugs in the reference replicated KV are caught by linearizability checks
cargo test --features bug-ack-before-fsync --test kv
cargo test --features bug-stale-read --test kv

# Diff two dumped execution traces
cargo run --bin clockwork-trace -- diff trace_a.log trace_b.log

# Measure deterministic simulation throughput
time cargo run --release --example bench
```

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — layered architecture, run loop, fault models, and determinism contract
- [docs/DECISIONS.md](docs/DECISIONS.md) — append-only Architecture Decision Records (ADR-001 through ADR-016)
- [docs/ROADMAP.md](docs/ROADMAP.md) — milestone breakdown and status (M0–M7)
- [CLAUDE.md](CLAUDE.md) / [AGENTS.md](AGENTS.md) — repository conventions and engineering rules

## License

Dual-licensed under either of:

- [MIT License](LICENSE-MIT)
- [Apache License, Version 2.0](LICENSE-APACHE)

at your option.
