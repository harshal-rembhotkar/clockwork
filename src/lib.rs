//! # clockwork: deterministic simulation testing for Rust
//!
//! `clockwork` runs async code on a **single-threaded executor** driven by a
//! **seeded RNG** and a **virtual clock**. One seed means one execution,
//! replayed bit-for-bit. This is the FoundationDB / TigerBeetle approach to
//! testing distributed systems: run thousands of seeds, and when one fails,
//! the seed is the whole bug report.
//!
//! ```
//! use std::time::Duration;
//! use clockwork::{Sim, time};
//!
//! let mut sim = Sim::new(42);
//! let elapsed = sim
//!     .block_on(async {
//!         let start = time::now();
//!         let a = clockwork::spawn(async {
//!             time::sleep(Duration::from_secs(3)).await;
//!             1
//!         });
//!         let b = clockwork::spawn(async {
//!             time::sleep(Duration::from_secs(5)).await;
//!             2
//!         });
//!         assert_eq!(a.await.unwrap() + b.await.unwrap(), 3);
//!         time::now() - start
//!     })
//!     .unwrap();
//! // Five virtual seconds pass instantly in real time.
//! assert_eq!(elapsed, Duration::from_secs(5));
//! ```
//!
//! ## The rules
//!
//! Code under simulation must not use wall-clock time, real threads, OS
//! randomness, or hash-ordered iteration. Use [`time`], [`spawn`], [`rng`],
//! and `BTreeMap`. See `CLAUDE.md` / `AGENTS.md` and `docs/ARCHITECTURE.md`.
//!
//! ## Finding and replaying bugs
//!
//! Sweep seeds with [`harness::check_seeds`]. A failure prints
//! `replay with CLOCKWORK_SEED=0x…`, and setting that variable re-runs exactly
//! that execution. [`harness::check_determinism`] runs a scenario twice and
//! pinpoints the first event where the runs diverge.

pub mod buggify;
pub mod disk;
pub mod harness;
pub mod kv;
pub mod linearizability;
pub mod net;
pub mod node;
pub mod rng;
pub mod shrink;
pub mod sync;
pub mod time;
pub mod trace;

mod context;
mod runtime;
mod task;

pub use runtime::{Config, Handle, Scheduling, Sim, SimError};
pub use task::{JoinError, JoinHandle, TaskId, YieldNow, spawn, yield_now};
