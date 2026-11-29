# Architecture

`clockwork` runs an entire distributed system (many nodes, their timers, their
network, and their disks) inside **one OS thread** on **one virtual clock**,
with every source of nondeterminism drawn from **one seed**. If a run fails,
the seed is the complete bug report.

> Status markers: ✅ implemented · 🚧 in progress · 📋 planned (see [ROADMAP.md](ROADMAP.md))

## Layers

```mermaid
flowchart TD
    W["Workload and invariants (user test code + KV ✅ M6)"] --> N["Nodes and lifecycle: crash, restart, clock skew, buggify ✅ M4"]
    N --> NET["Simulated network ✅ M2"]
    N --> DISK["Simulated disk ✅ M3"]
    NET --> CORE
    DISK --> CORE
    subgraph CORE["Deterministic core ✅ M1"]
        EX["Executor: runtime.rs, task.rs"]
        CLK["Virtual clock and timers: time.rs"]
        RNG["Seeded RNG streams: rng.rs"]
        TR["Trace and hash: trace.rs"]
    end
    H["Harness: seed sweep, replay, determinism check"] --> W
```

Each layer talks only to the layer beneath it. The network and disk are not
special: they are ordinary library code built on `spawn`, timers, and their own
RNG stream. This keeps the core small and makes every fault replayable for free.

## Module map

| Module | Responsibility |
|---|---|
| `runtime.rs` | `Sim`, `Config`, `Handle`, `SimError`, and **the run loop**. Owns tasks, ready queue, timers, clock, RNG streams (`scheduler`, `user`, `net`, `disk`), trace. |
| `task.rs` | `TaskId`, `JoinHandle`, `JoinError`, `yield_now`, and the waker. |
| `time.rs` | Virtual `Instant`, `Sleep`, `sleep`, `sleep_until`, `timeout`, `now`. |
| `rng.rs` | `SplitMix64`, `DetRng` (xoshiro256\*\*), stream derivation, `with_rng`. |
| `trace.rs` | `TraceEvent`, the FNV-1a running hash, `record`, divergence finder. |
| `sync.rs` | Single-threaded `oneshot` and unbounded `mpsc` channels. |
| `net.rs` | `NodeId`, `Network`, `Endpoint`, `NetSender`, `NetConfig`, `PartitionSchedule` (M2). |
| `disk.rs` | `DiskId`, `Disk`, `DiskConfig`, `DiskError`, volatile cache vs durable sectors (M3). |
| `node.rs` | `Cluster`, `NodeConfig`, `NodeContext`, `ClockSkew`, crash/restart lifecycle (M4). |
| `buggify.rs` | `buggify!()` fault points and `BuggifyReport` fault-point coverage (M4, M7). |
| `harness.rs` | `check_seeds`, `sweep_seeds`, `check_determinism`, `SwarmProfile`, `liveness_phase`, env seed parsing (M1, M5). |
| `linearizability.rs` | `History`, `KvOp`, `KvRet`, `check_linearizability` (M5). |
| `kv.rs` | Reference replicated KV (`KvCluster`, `KvBugConfig`) with planted feature-flagged bugs (M6). |
| `shrink.rs` | `FaultMask`, `shrink_failure` delta-debugging + binary-search shrinker (M7). |
| `bin/clockwork-trace.rs` | CLI tool for diffing dumped trace files (M7). |
| `context.rs` | Thread-local "current simulation" used by the free functions. |

## The run loop

`Sim::block_on(main)` spawns `main` as a task and then loops:

```mermaid
flowchart TD
    A{"main finished?"} -- yes --> R["return Ok(output)"]
    A -- no --> B{"ready queue empty?"}
    B -- no --> C["scheduler RNG picks one ready task"] --> D["poll it once"] --> A
    B -- yes --> E{"any live timer?"}
    E -- no --> F["Err(Deadlock)"]
    E -- yes --> G["jump clock to the earliest deadline, wake every timer due at that instant"] --> A
```

Properties that follow from this loop:

- **Time is free.** An hour of simulated idle time costs one loop iteration.
- **Time never moves while work is runnable.** A busy task cannot observe the
  clock advancing under it. Simulated CPU cost, if ever needed, will be modelled
  explicitly with `sleep`.
- **Interleavings are explored, not fixed.** With `Scheduling::Random` (the default)
  the scheduler RNG chooses which ready task runs next. Across seeds this
  explores different orderings of the same logical events, which is what
  surfaces races. `Scheduling::Fifo` is available for debugging.
- **Deadlock is detectable.** No runnable task and no timer while `main` is
  unfinished means nothing can ever happen again, so the run fails with
  `SimError::Deadlock`.
- **Runaway runs are bounded.** `Config::max_steps` and `Config::max_time` turn
  livelocks and endless heartbeats into `SimError::StepLimit` / `TimeLimit`.

### Tasks and wakers

- A task is a `Pin<Box<dyn Future<Output = ()>>>` stored in a `BTreeMap<TaskId, Task>`.
  Futures need not be `Send`.
- While a task is polled, its future is **taken out** of the map, so the task
  can spawn, abort, or record without any `RefCell` re-entrancy.
- Each task has one waker (`Arc<TaskWaker>`). Waking sets a `queued` flag and
  pushes the id onto the shared ready queue once. The flag is cleared just
  before the poll, so a wake during a poll re-queues the task.
- Waking from a foreign OS thread panics.
- `JoinHandle<T>` resolves to `Result<T, JoinError>`. Aborting a task removes it,
  marks its join state `Cancelled`, wakes the joiner, and then drops the future
  outside any borrow.
- `block_on` returns as soon as `main` finishes. Other tasks stay parked and
  resume on the next `block_on`. They are dropped when the `Sim` is dropped,
  which also breaks the `Rc` cycle between tasks and the runtime.

### Timers

- `BinaryHeap<Reverse<(deadline, timer_id)>>` plus a `BTreeMap<timer_id, entry>`.
  Cancelling (dropping a `Sleep`) removes the map entry. Heap entries are
  deleted lazily, so a cancelled deadline never advances the clock.
- Timers that share a deadline fire in registration order. Their tasks then
  enter the ready queue, where the scheduler RNG decides their run order.

## Determinism contract

A run is a pure function of `(code, Config)`. To keep it so:

1. **Seeded randomness only.** `DetRng::for_stream(seed, label)` derives
   independent streams: `"scheduler"`, `"user"`, `"net"`, `"disk"`, `"buggify"`,
   and `"swarm"`. `Handle::fork_rng(label)` gives a component or node its own
   stream.
2. **Virtual time only.** `Instant` is nanoseconds since simulation start (u64).
3. **One thread.** Runtime handles are `!Send`. The thread-local context is set
   only for the duration of `block_on`.
4. **Ordered collections only.** `BTreeMap` / `VecDeque` / `Vec`. Hash-ordered
   collections are banned by clippy.
5. **Observable replay.** Every spawn, poll, completion, abort, clock advance,
   and user `record` call updates a 64-bit FNV-1a **trace hash**. When
   `Config::record_trace` is on, the full event list is kept too.
   `harness::check_determinism` runs a scenario twice and reports the first
   divergent event.

`tests/golden.rs` pins one scenario's hash. This catches accidental changes to
scheduling or RNG consumption across commits.

## Simulated network ✅ M2

- `Network` holds `NodeId`s, `Endpoint<M>` / `NetSender<M>` handles, and
  per-node `mpsc` inboxes. `Endpoint::send(to, msg)` spawns a delivery task
  that sleeps until `deliver_at` (drawn from `"net"`), re-checks partitions on
  arrival, and pushes `(from, msg)` into the recipient inbox.
- Faults configured in `NetConfig`: **drop**, **duplicate**, **delay** (normal
  and long-tail distribution), **reorder** (independent latencies, or
  `fifo_per_link` monotonicity), and **partitions** (`partition(a, b)`,
  `isolate(node)`, `heal()`, plus optional `PartitionSchedule` driven by a
  `Weak`-held background task).
- Every send, delivery, drop (`Fault`, `Partition`, `NoRoute`, `Closed`),
  partition, and heal emits a `TraceEvent::Net*`.

## Simulated disk ✅ M3

- `Disk` holds sector-addressed contents (default 4 KiB) split into a
  **durable** `BTreeMap<u64, Vec<u8>>` image and a **volatile** write cache.
- `write` validates alignment and bounds, sleeps for op latency, and inserts
  sectors into the volatile cache. `fsync` flushes them to the durable image—or
  fails with `DiskError::FsyncFailed`, applying an independent 50% random subset
  of dirty sectors and clearing the cache.
- `crash()` increments a generation counter (aborting in-flight ops with
  `DiskError::Crashed`) and resolves unsynced writes through the fault model:
  lost, persisted, or **torn** (shuffled dirty prefix, with optional random
  byte-offset partial-sector tearing).
- `read` serves from volatile cache then durable image, injecting optional
  `DiskError::IoError` and latent single-bit flips (`bit_flip_probability` /
  `corrupt_sector`). All choices come from `"disk"` and emit `TraceEvent::Disk*`.
