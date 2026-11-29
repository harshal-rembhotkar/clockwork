# Roadmap

Each milestone ends in a state where `fmt`, `clippy`, and `test` pass and the
docs describe the code as it is.

Status: ✅ done · 🚧 in progress · 📋 planned

| # | Milestone | Status |
|---|---|---|
| M0 | Foundations: repo, conventions, docs, lint guards | ✅ |
| M1 | Deterministic core: executor, virtual clock, seeded RNG, trace, harness | ✅ |
| M2 | Simulated network: delay, drop, duplicate, reorder, partition | ✅ |
| M3 | Simulated disk: torn writes, fsync failure, crash loss, corruption | ✅ |
| M4 | Nodes and lifecycle: crash/restart, clock skew, buggify | 📋 |
| M5 | Checking harness: seed sweeps, swarm testing, invariants, liveness | 📋 |
| M6 | Reference system: replicated KV that finds real (planted) bugs | 📋 |
| M7 | Tooling: trace diff/dump, failure shrinking, performance | 📋 |

---

## M0: Foundations

- [x] `CLAUDE.md` / `AGENTS.md` shared conventions, with a sync test
- [x] `docs/ARCHITECTURE.md`, `docs/ROADMAP.md`, `docs/DECISIONS.md`
- [x] Cargo crate, lints (`unsafe_code = forbid`, `missing_docs`)
- [x] `clippy.toml` bans wall-clock time, real threads, and hash-ordered collections

## M1: Deterministic core

**Goal:** async code runs on a single-threaded executor whose every choice
comes from a seed, and replays exactly.

- [x] `DetRng` (xoshiro256\*\*) and `SplitMix64` with published test vectors.
      Unbiased ranges, `chance`, `shuffle`, `choose`, `fork`, and named streams.
- [x] Virtual `Instant`. `sleep`, `sleep_until`, `timeout`, `now`.
      Timer heap with cancellation.
- [x] Executor: `Sim::block_on`, `spawn`, `JoinHandle` (await, abort, detach),
      `yield_now`, random or FIFO scheduling
- [x] Run-loop guards: deadlock detection, `max_steps`, `max_time`,
      poisoning after a panic
- [x] Trace: event log, FNV-1a hash, user `record`, first-divergence finder
- [x] `sync::oneshot`, `sync::mpsc::unbounded`
- [x] Harness: `check_seeds` (reports the failing seed and honours `CLOCKWORK_SEED`)
      and `check_determinism`
- [x] Tests: unit, integration, golden trace hash, bug-finding demo
      (`examples/lost_update.rs`)

**Exit criteria:** the same seed gives an identical trace across runs.
A planted race is found by seed sweep and reproduces from its seed.
No wall-clock time or threads anywhere (clippy-enforced).

## M2: Simulated network

- [x] `NodeId`, `Network`, `Endpoint<M>`, `NetSender<M>` with `send` / `recv`.
      Messages are typed (`M: Clone + 'static`). There is no serialisation in
      the simulator.
- [x] `NetConfig`: latency distribution (min, max, tail probability), drop,
      duplicate, per-link FIFO toggle (off gives reordering)
- [x] Partitions: `partition(set_a, set_b)`, `isolate(node)`, `heal()`, and a
      random `PartitionSchedule`
- [x] Trace events for send, deliver, drop, partition, and heal. Determinism
      tests and seed sweep.
- **Exit:** a ping-pong and a broadcast workload run under every fault type.
  Message counts and the trace replay from seed.

## M3: Simulated disk

- [x] `Disk` (`DiskId`) per node: sector-addressed `read`, `write`, `fsync`.
      Volatile cache plus durable image.
- [x] Faults: fsync failure, torn writes on crash (shuffled prefix of sectors +
      partial-sector byte tearing), lost unsynced writes, read errors, latent
      bit-flip corruption, op latency
- [x] `crash()` on the disk resolves the volatile cache through the fault model
      and fails in-flight ops with `DiskError::Crashed`
- **Exit:** a write-ahead-log workload detects torn and lost writes via
  checksums, under seed sweep.

## M4: Nodes and lifecycle

- `Node` groups the tasks, endpoint, and disk of one process. Every spawned task
  is tagged with its node.
- `kill(node)`: abort its tasks, drop in-flight inbound messages, crash its disk.
  `restart(node, boot_fn)`.
- Per-node clock offset and drift (`node_now()`). The global clock stays the
  single source of truth.
- `buggify!()`-style fault points, enabled per seed
- **Exit:** a crash/restart loop over a durable counter preserves acknowledged writes.

## M5: Checking harness

- Seed sweeps from env (`CLOCKWORK_SEEDS=N`, `CLOCKWORK_SEED_START`). Failure summaries.
- Swarm testing: each seed randomises which faults are on and how aggressive they are
- History recorder plus a linearizability checker for register/KV histories
- Liveness phase: heal all faults, then require progress within a deadline
- **Exit:** one command sweeps 10k seeds of a workload and prints replay commands
  for failures.

## M6: Reference system

- A small replicated KV (primary-backup with view change, or minimal Raft)
- Planted bugs behind feature flags (for example, ack before fsync, stale read
  after partition), each found by the harness within N seeds
- **Exit:** CI runs a fixed seed range, and each planted bug has a pinned-seed
  regression test.

## M7: Tooling

- Trace dump to a file and a trace diff CLI for divergence hunting
- Shrinking: minimise the fault schedule and step count for a failing seed
- Throughput benchmark (simulated steps/sec) with regression tracking
- Fault-point coverage report
