# Decisions

An append-only log of architecture decisions. To change a decision, add a new
ADR that supersedes the old one, and mark the old one `Superseded by ADR-NNN`.

Format: **Context**, then **Decision**, then **Consequences**.

---

## ADR-001: Own PRNG (xoshiro256\*\* seeded via SplitMix64), no `rand` crate

- **Status:** Accepted (M1)
- **Context:** Replay must hold across toolchains and dependency upgrades.
  `rand`'s `StdRng` algorithm is explicitly not stable across versions, and
  its distribution code can change how many draws it makes.
- **Decision:** Implement xoshiro256\*\* (state expanded from the seed by
  SplitMix64) in `rng.rs`, along with our own range, float, and shuffle
  algorithms. Pin both against published test vectors.
- **Consequences:** About 150 lines that we own forever. Every draw count is
  under our control. Not cryptographic, which is fine here.

## ADR-002: Single-threaded executor with `!Send` handles

- **Status:** Accepted (M1)
- **Context:** Real threads make interleavings depend on the OS scheduler.
- **Decision:** One executor on one thread. Internal state uses
  `Rc`/`RefCell`/`Cell`, and task futures need not be `Send`.
- **Consequences:** No accidental parallelism. Simulated "concurrency" is
  interleaving at `.await` points, chosen by the scheduler RNG. Throughput is
  bounded by one core. Run many seeds in parallel processes instead.

## ADR-003: Event-driven virtual time (jump to the next timer)

- **Status:** Accepted (M1)
- **Context:** Options were fixed ticks (TigerBeetle) or event-driven jumps
  (FoundationDB).
- **Decision:** The clock moves only in the run loop, only when the ready
  queue is empty, straight to the earliest live deadline. Polls take zero
  virtual time.
- **Consequences:** Idle time is free and timer resolution is exact
  nanoseconds. CPU cost is not modelled. If it is needed later, it will be an
  explicit opt-in such as a per-poll cost, under a new ADR.

## ADR-004: Randomised choice among ready tasks

- **Status:** Accepted (M1)
- **Context:** FIFO scheduling explores only one interleaving per logical
  schedule and hides races.
- **Decision:** The default `Scheduling::Random` picks a uniformly random ready
  task using the `"scheduler"` RNG stream. `Scheduling::Fifo` exists for
  debugging.
- **Consequences:** Different seeds explore different interleavings. Fairness
  is probabilistic, and `max_steps` catches livelock.

## ADR-005: Independent named RNG streams per subsystem

- **Status:** Accepted (M1)
- **Context:** With one global stream, adding a single draw anywhere (for
  example a new network fault) changes every later decision, so seeds found
  before a change become useless for unrelated subsystems.
- **Decision:** `DetRng::for_stream(seed, label)` derives an independent stream
  per subsystem. M1 has `"scheduler"` and `"user"`. Later milestones add
  `"net"` and `"disk"`. `Handle::fork_rng(label)` provides more.
- **Consequences:** Better seed stability under local changes. Replay still
  requires the same code. Stability across code changes is best-effort, not a
  guarantee.

## ADR-006: Thread-local context plus explicit `Handle`

- **Status:** Accepted (M1)
- **Context:** Node code wants ergonomic `clockwork::spawn(...)` /
  `time::sleep(...)`, while library internals want explicit dependencies.
- **Decision:** `Sim::block_on` installs its `Handle` in a thread-local for the
  duration of the call. Free functions delegate to `Handle::current()`.
  Internals hold `Handle` clones explicitly. Nested simulations on one thread
  panic.
- **Consequences:** Calling a free function outside a simulation panics with a
  clear `clockwork:` message. Different test threads each get their own
  simulation, because the context is per thread.

## ADR-007: A panic in any task fails the simulation; the `Sim` is poisoned afterwards

- **Status:** Accepted (M1)
- **Context:** Swallowing task panics, as tokio does with `JoinError::Panic`,
  hides assertion failures in DST.
- **Decision:** Panics unwind out of `block_on`. The harness catches them only
  to print the seed, then resumes unwinding. A `Sim` that panicked mid-poll
  refuses to run again.
- **Consequences:** `assert!` inside node code is the invariant mechanism.
  `JoinError` has only `Cancelled`.

## ADR-008: Ban hash-ordered collections

- **Status:** Accepted (M1)
- **Context:** `HashMap`/`HashSet` with `RandomState` iterate in a
  per-process random order.
- **Decision:** `clippy.toml` disallows `std::collections::{HashMap, HashSet}`.
  Use `BTreeMap`/`BTreeSet`/`Vec`.
- **Consequences:** Small constant-factor cost. The trace stays stable.

## ADR-009: FNV-1a 64-bit trace hash

- **Status:** Accepted (M1)
- **Context:** We need a cheap, stable fingerprint of a run.
  `DefaultHasher`'s algorithm is unspecified across Rust releases.
- **Decision:** Hash every `TraceEvent` field (little-endian) with our own FNV-1a 64.
- **Consequences:** Not collision-resistant against adversaries, which is
  irrelevant here. Stable forever, so it can be pinned in golden tests.

## ADR-010: Zero dependencies

- **Status:** Accepted (M1)
- **Context:** Every dependency is a potential source of hidden threads,
  clocks, randomness, and replay drift on upgrade.
- **Decision:** The crate has no dependencies, including dev-dependencies.
  Adding one requires a new ADR.
- **Consequences:** We write small primitives ourselves (RNG, channels, hash).

## ADR-011: Single crate with modules

- **Status:** Accepted (M1)
- **Context:** A workspace of crates (core, net, disk) adds ceremony before
  the boundaries are proven.
- **Decision:** One crate, `clockwork`, with one module per subsystem. Revisit
  when a module needs independent versioning or heavy optional dependencies.
- **Consequences:** Internal APIs can be `pub(crate)`. Splitting later is mechanical.

## ADR-012: `Arc<Mutex>` waker with a foreign-thread guard

- **Status:** Accepted (M1)
- **Context:** `std::task::Waker` must be `Send + Sync`, so the waker cannot
  hold an `Rc`. Implementing a custom `RawWaker` would need `unsafe`, which
  is forbidden.
- **Decision:** `TaskWaker` implements `std::task::Wake`. It holds the task id,
  an `AtomicBool` "queued" flag, an `Arc<Mutex<VecDeque<TaskId>>>` ready queue,
  and the owning `ThreadId`. Waking from any other thread panics.
- **Consequences:** The mutex and atomic are never contended, so their cost is
  negligible. This is the only sanctioned use of synchronisation primitives.

## ADR-013: `block_on` returns when `main` completes; background tasks persist

- **Status:** Accepted (M1)
- **Context:** Tests often want to stop as soon as the workload finishes,
  even though servers, heartbeats, and similar tasks run forever.
- **Decision:** `block_on` returns as soon as its root future completes. Other
  tasks remain parked in the `Sim`, resume on a later `block_on`, and are
  dropped with the `Sim`.
- **Consequences:** No implicit "wait for all tasks". A workload that needs
  quiescence must await its tasks explicitly.

## ADR-014: Sanctioned `#[allow(clippy::disallowed_methods)]` for testing the foreign-thread guard

- **Status:** Accepted (M1)
- **Context:** ADR-012 requires `TaskWaker` to panic when woken from a foreign OS
  thread. Verifying that invariant in an integration test requires spawning one
  real OS thread outside the simulation.
- **Decision:** Allow `clippy::disallowed_methods` solely on the
  `std::thread::spawn` call in `tests/executor.rs` (`waking_from_foreign_thread_panics`),
  after `Sim::block_on` has returned.
- **Consequences:** The foreign-thread waker guard stays tested under `-D warnings`
  without weakening `clippy.toml` for the library or simulated workloads.

## ADR-015: Subsystem RNG streams on `Inner` and generation-guarded disk operations

- **Status:** Accepted (M2, M3)
- **Context:** Network and disk simulations need independent RNG streams
  (`"net"` and `"disk"`) so their fault draws never shift `"scheduler"` or
  `"user"` draws, even when multiple `Disk` or `Network` instances exist. In
  addition, disk power loss (`crash()`) can happen while `read`/`write`/`fsync`
  futures are suspended on latency timers.
- **Decision:** Store `net_rng` and `disk_rng` (derived via `DetRng::for_stream`)
  on `runtime::Inner` alongside `scheduler_rng` and `user_rng`. Give `Disk` a
  monotonic `generation` counter incremented by `crash()` so in-flight I/O
  observing a generation mismatch returns `Err(DiskError::Crashed)` without
  mutating post-crash state.
- **Consequences:** Existing M1 traces (including `tests/golden.rs`) remain
  bit-for-bit identical, multiple disks/networks share deterministic subsystem
  streams in operation order, and concurrent crash/I/O races are safe and explicit.

## ADR-016: Detached simulator-internal tasks and per-node inbox generations

- **Status:** Accepted (M4)
- **Context:** In M4 every task spawned inside a node inherits that node's
  `NodeId` so `Cluster::kill` aborts all of its tasks. However, `NetSender::send`
  is called from inside a node and spawns an async packet-delivery task. If that
  delivery task inherited the sender's `NodeId`, killing the sender would cancel
  packets already on the wire; conversely, restarting a killed receiver with the
  same `NodeId` must not receive stale pre-crash packets.
- **Decision:** Spawn network delivery tasks via `Handle::spawn_detached_system`
  (`node = None`), and track a monotonic per-node inbox generation in `Network`
  so packets addressed to an earlier generation are dropped on arrival.
- **Consequences:** In-flight packets from a killed sender remain on the wire
  realistically, while in-flight packets to a killed receiver are reliably
  dropped even if the receiver restarts quickly.
