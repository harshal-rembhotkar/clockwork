# AGENTS.md

Conventions for any coding agent (Codex, Gemini, Cursor, Aider, Claude, and others)
working in this repository.

Everything below the marker is shared **verbatim** with [CLAUDE.md](CLAUDE.md).
`tests/docs_sync.rs` fails the build if the two copies drift, so edit both.

<!-- BEGIN SHARED CONVENTIONS -->

## Project

`clockwork` is a deterministic simulation testing (DST) framework for Rust, in the
style of FoundationDB and TigerBeetle. A whole distributed system runs inside
one single-threaded executor driven by a seeded RNG and a virtual clock, on
top of a simulated network and disk that inject faults.

**The contract: one seed means one execution, replayed bit-for-bit, forever.**

Read these before making changes:

- `docs/ARCHITECTURE.md`: components, the run loop, and the determinism contract
- `docs/ROADMAP.md`: milestones and what is in scope now
- `docs/DECISIONS.md`: the decision log. Do not re-litigate an accepted ADR
  without writing a superseding one.

## The prime rule: never use wall-clock time or real threads

Inside the library, and in any code that runs under the simulator:

| Forbidden | Use instead |
|---|---|
| `std::time::Instant`, `SystemTime`, `thread::sleep` | `clockwork::time::{now, sleep, sleep_until, timeout}` |
| `std::thread::spawn` / `scope` / `Builder`, rayon, tokio, async-std | `clockwork::spawn` |
| OS randomness (`rand::thread_rng`, `getrandom`, `RandomState`) | `clockwork::rng::with_rng`, `Handle::fork_rng` |
| `HashMap` / `HashSet` (random iteration order) | `BTreeMap` / `BTreeSet` / `Vec` |
| Real I/O (`std::net`, `std::fs`) in simulated code | the simulated network and disk (milestones 2 and 3) |
| Atomics/mutexes to synchronise tasks | `Cell` / `RefCell` and `clockwork::sync` |

`clippy.toml` enforces most of this (`disallowed-methods` / `disallowed-types`).
Never add `#[allow(clippy::disallowed_methods)]` or `#[allow(clippy::disallowed_types)]`
without an ADR in `docs/DECISIONS.md`.

The sanctioned exceptions, each covered by an ADR:

- The harness may read `CLOCKWORK_SEED` from the environment *before* a simulation starts.
- The waker uses `Arc<Mutex<..>>` and an atomic flag because `std::task::Waker`
  must be `Send + Sync`. It panics if it is woken from a foreign thread.

## Commands

```sh
cargo build                                    # build
cargo test                                     # all unit + integration + doc tests
cargo test --test determinism                  # one integration test file
CLOCKWORK_SEED=0x2a cargo test <name> -- --nocapture   # replay one failing seed
cargo clippy --all-targets -- -D warnings      # lint (includes determinism guards)
cargo fmt --all -- --check                     # formatting
cargo doc --no-deps                            # API docs
cargo run --example lost_update                # demo: find a race by seed sweep
```

Before you call a change done, `cargo fmt --all -- --check`,
`cargo clippy --all-targets -- -D warnings`, and `cargo test` must all pass.

## Code style

- Rust edition 2024, stable toolchain. **Zero runtime dependencies** (ADR-010).
  Adding any dependency, including dev-dependencies, needs an ADR.
- `unsafe` is forbidden crate-wide. Every public item has a doc comment.
- One concept per module. Keep the run loop in `runtime.rs` readable top to bottom.
- Expected failures return `Result` (`SimError`, `JoinError`, `Elapsed`, channel errors).
  API misuse and broken invariants panic, with messages prefixed `clockwork:`.
- In library code use `expect("why this cannot fail")`, not bare `unwrap()`.
- Never hold a `RefCell` borrow across a `poll`, a waker call, or the drop of a
  user future. Take the value out, release the borrow, then call out.
- Prefer explicit names (`deadline`, `live_tasks`) over abbreviations.
  Use `Instant` for virtual instants and `std::time::Duration` for spans.

## Architecture rules

1. **All nondeterminism flows from the seed.** Every RNG is derived from
   `Config::seed` through `DetRng::for_stream(seed, "<label>")`.
2. **One RNG stream per subsystem** (`scheduler`, `user`, then `net` and `disk`), so
   a change in one subsystem's draw count does not shift another's choices.
3. **Only the run loop moves the clock.** Time advances only when no task is
   runnable, and it jumps straight to the earliest pending timer.
4. **Single-threaded by construction.** Runtime types are `!Send` (`Rc`/`RefCell`).
   Do not make them `Send`.
5. **Every scheduling-relevant event goes into the trace.** Each new event source
   (network delivery, disk completion, fault) must emit a `TraceEvent` so that
   `check_determinism` covers it.
6. **Deterministic iteration only.** No iteration over hash-ordered collections.
7. **Faults come from config and the subsystem RNG,** never from ad-hoc code paths.
8. **A panic in any task fails the whole simulation.** The harness reports the seed.
   After a panic the `Sim` is poisoned and refuses to run.

## Testing rules

- Anything that runs a simulation should sweep seeds with `harness::check_seeds`.
  Every new subsystem needs at least one `harness::check_determinism` test.
- When a seed finds a bug, add a regression test pinned to that seed.
- `tests/golden.rs` pins the trace hash of a fixed scenario. If you change
  scheduling or RNG consumption **on purpose**, update the constant and record
  why in `docs/DECISIONS.md`. If it changes by accident, you broke replay.
- Tests must never depend on real elapsed time.

## Documentation rules

- Changed module boundaries, the run loop, or the determinism contract: update `docs/ARCHITECTURE.md`.
- Made a non-obvious choice: add an ADR to `docs/DECISIONS.md`. The log is
  append-only, so supersede an old ADR instead of editing it.
- Landed or re-scoped a milestone item: update its status in `docs/ROADMAP.md`.
