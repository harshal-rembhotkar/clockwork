# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-05

### Added

- **Deterministic executor & virtual clock** (`runtime`, `task`, `time`, `sync`):
  - Single-threaded `!Send` async runtime (`Sim`, `Config`, `Handle`) with `Scheduling::Random` and `Scheduling::Fifo`.
  - Event-driven nanosecond virtual clock (`Instant`, `sleep`, `sleep_until`, `timeout`, `timeout_at`) with lazy-deletion timer heap and compaction.
  - Deadlock detection (`SimError::Deadlock`), resumable `max_steps` / `max_time` guards (`Sim::set_max_steps`, `Sim::set_max_time`), panic poisoning, and foreign-thread `Waker` panic guard.
  - Single-threaded `sync::oneshot` and `sync::mpsc::unbounded` channels.
- **Seeded PRNG** (`rng`):
  - Custom zero-dependency `SplitMix64` and `xoshiro256**` (`DetRng`) pinned to reference vectors.
  - Isolated per-subsystem RNG streams (`"scheduler"`, `"user"`, `"net"`, `"disk"`, `"buggify"`, `"swarm"`) and `Handle::fork_rng`.
- **Simulated network** (`net`):
  - Typed message passing (`NodeId`, `Network<M>`, `Endpoint<M>`, `NetSender<M>`).
  - Normal and tail latency distributions, drops, duplicates, natural reordering vs. per-link FIFO queues, explicit partitions (`partition`, `isolate`, `heal`), and automatic `PartitionSchedule`.
  - Per-node inbox generations so in-flight messages to killed nodes drop on arrival.
- **Simulated disk** (`disk`):
  - Sparse sector-addressed durable storage plus volatile write cache (`DiskId`, `Disk`, `DiskConfig`, `DiskError`).
  - Configurable op/`fsync` latency, `fsync` failure subsets, torn writes on `crash()` (shuffled dirty prefix + optional partial-sector byte tearing), read I/O errors, latent single-bit flips, and generation-guarded in-flight crash errors.
- **Nodes, clock skew & fault points** (`node`, `buggify`):
  - `Cluster` lifecycle (`start`, `kill`, `restart`) with automatic task `NodeId` inheritance and per-node `ClockSkew` (offset + ppm drift).
  - `buggify!()` fault injection macro and `BuggifyReport` fault-point coverage tracking.
- **Verification harness & linearizability** (`harness`, `linearizability`):
  - Env-driven seed sweeps (`CLOCKWORK_SEED`, `CLOCKWORK_SEEDS`, `CLOCKWORK_SEED_START`), `check_seeds`, `sweep_seeds`, `check_determinism`, per-seed `SwarmProfile`, and post-heal `liveness_phase`.
  - Register/KV `History` recorder and bounded linearizability checker (`check_linearizability`, `check_linearizability_with_budget`) supporting `Get`, `Put`, `Cas`, and `Delete`.
- **Reference system & tooling** (`kv`, `trace`, `shrink`, `clockwork-trace`):
  - Primary-backup replicated KV (`KvCluster`) with view fencing, checksummed WAL persistence, and feature-flagged fault injection (`bug-ack-before-fsync`, `bug-stale-read`).
  - Stable 64-bit FNV-1a execution trace hashing, trace file dump/diff (`write_trace_file`, `diff_trace_files`), `clockwork-trace` diff CLI, and `shrink_failure` fault/step shrinker.
  - Compile-time determinism lint guards (`clippy.toml`), GitHub Actions CI workflow, and `examples/lost_update` + `examples/bench`.

[Unreleased]: https://github.com/harshal-rembhotkar/clockwork/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/harshal-rembhotkar/clockwork/releases/tag/v0.1.0
