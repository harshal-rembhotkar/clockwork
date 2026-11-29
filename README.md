# clockwork

Deterministic simulation testing (DST) for Rust, in the style of FoundationDB
and TigerBeetle.

Run an entire distributed system—tasks, timers, and (in upcoming milestones)
simulated network and disk faults—on a **single-threaded executor** driven by a
**seeded RNG** and a **virtual clock**. **One seed means one execution, replayed
bit-for-bit, forever.**

## Quick start

```rust
use std::time::Duration;
use clockwork::{Sim, time};

let mut sim = Sim::new(42);
let elapsed = sim
    .block_on(async {
        let start = time::now();
        let a = clockwork::spawn(async {
            time::sleep(Duration::from_secs(3)).await;
            1
        });
        let b = clockwork::spawn(async {
            time::sleep(Duration::from_secs(5)).await;
            2
        });
        assert_eq!(a.await.unwrap() + b.await.unwrap(), 3);
        time::now() - start
    })
    .unwrap();

assert_eq!(elapsed, Duration::from_secs(5));
```

## Commands

```sh
cargo test                                            # unit, integration, and doc tests
cargo run --example lost_update                       # find a race by seed sweep
CLOCKWORK_SEED=0x0 cargo run --example lost_update    # replay a specific seed
cargo clippy --all-targets -- -D warnings             # lint (includes determinism guards)
cargo fmt --all -- --check                            # formatting
```

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): layered design, run loop, determinism contract
- [docs/ROADMAP.md](docs/ROADMAP.md): milestones M0–M7
- [docs/DECISIONS.md](docs/DECISIONS.md): architecture decision records (ADRs)
- [CLAUDE.md](CLAUDE.md) / [AGENTS.md](AGENTS.md): conventions and determinism rules
