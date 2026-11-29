//! Seed sweeping, replay, and determinism checking.
//!
//! ```
//! use clockwork::{harness, Sim, time};
//! use std::time::Duration;
//!
//! harness::check_seeds(0..20, |seed| {
//!     let mut sim = Sim::new(seed);
//!     sim.block_on(async {
//!         let delay = clockwork::rng::with_rng(|rng| rng.range(1..100));
//!         time::sleep(Duration::from_millis(delay)).await;
//!         assert!(time::now().since_start() < Duration::from_secs(1));
//!     })
//!     .unwrap();
//! });
//! ```
//!
//! If a seed fails, `check_seeds` prints
//! `clockwork: seed 0x… failed; replay with CLOCKWORK_SEED=0x…` and re-raises the
//! panic. Setting `CLOCKWORK_SEED` makes every `check_seeds` call run only that seed.

use std::env::{self, VarError};
use std::fmt;
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::time::Duration;

use crate::disk::DiskConfig;
use crate::net::{NetConfig, Network, NodeId, PartitionSchedule};
use crate::node::ClockSkew;
use crate::rng::DetRng;
use crate::runtime::{Config, Sim};
use crate::time;
use crate::trace::first_divergence;

/// Environment variable that pins `check_seeds` / `sweep_seeds` to a single seed.
pub const SEED_ENV: &str = "CLOCKWORK_SEED";

/// Environment variable controlling how many seeds `seeds_from_env` sweeps.
pub const SEEDS_ENV: &str = "CLOCKWORK_SEEDS";

/// Environment variable controlling the starting seed for `seeds_from_env`.
pub const SEED_START_ENV: &str = "CLOCKWORK_SEED_START";

/// Parses a seed written as decimal or as `0x`-prefixed hex. `_` separators are allowed.
pub fn parse_seed(text: &str) -> Option<u64> {
    let text = text.trim().replace('_', "");
    match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        Some(hex) => u64::from_str_radix(hex, 16).ok(),
        None => text.parse().ok(),
    }
}

/// Reads [`SEED_ENV`]. This is the one sanctioned read of process state, and
/// it happens before any simulation starts.
///
/// # Panics
///
/// Panics if the variable is set but is not a valid seed.
pub fn seed_from_env() -> Option<u64> {
    match env::var(SEED_ENV) {
        Ok(text) => Some(parse_seed(&text).unwrap_or_else(|| {
            panic!(
                "clockwork: {SEED_ENV}={text:?} is not a valid seed (use decimal or 0x-prefixed hex)"
            )
        })),
        Err(VarError::NotPresent) => None,
        Err(VarError::NotUnicode(text)) => {
            panic!("clockwork: {SEED_ENV}={text:?} is not valid unicode")
        }
    }
}

/// The message printed when `seed` fails.
pub fn replay_hint(seed: u64) -> String {
    format!("clockwork: seed {seed:#x} failed; replay with {SEED_ENV}={seed:#x}")
}

/// Runs `test` once per seed and returns how many seeds ran.
///
/// If [`SEED_ENV`] is set, only that seed runs. If `test` panics for a seed,
/// the replay hint is printed to stderr and the panic is resumed, so the
/// surrounding `#[test]` fails.
pub fn check_seeds<I, F>(seeds: I, mut test: F) -> usize
where
    I: IntoIterator<Item = u64>,
    F: FnMut(u64),
{
    if let Some(seed) = seed_from_env() {
        run_seed(seed, &mut test);
        return 1;
    }
    let mut count = 0;
    for seed in seeds {
        run_seed(seed, &mut test);
        count += 1;
    }
    count
}

fn run_seed<F: FnMut(u64)>(seed: u64, test: &mut F) {
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| test(seed))) {
        eprintln!("{}", replay_hint(seed));
        panic::resume_unwind(payload);
    }
}

/// Runs `scenario` twice on fresh simulations built from `config` (with
/// trace recording forced on), and asserts that both runs produce identical
/// traces. Returns the trace hash.
///
/// Use it to catch nondeterminism that leaks into simulated code: a
/// `HashMap` iteration, a wall-clock read, or state carried between runs.
///
/// # Panics
///
/// Panics with the first divergent event if the runs differ.
pub fn check_determinism<F>(config: Config, mut scenario: F) -> u64
where
    F: FnMut(&mut Sim),
{
    let config = config.record_trace(true);
    let mut run = || {
        let mut sim = Sim::with_config(config.clone());
        scenario(&mut sim);
        let events = sim
            .trace_events()
            .expect("clockwork: trace recording was enabled");
        (sim.trace_hash(), events)
    };
    let (first_hash, first_events) = run();
    let (second_hash, second_events) = run();
    if let Some(divergence) = first_divergence(&first_events, &second_events) {
        panic!(
            "clockwork: nondeterminism detected for seed {:#x}: {divergence}",
            config.seed
        );
    }
    assert_eq!(
        first_hash, second_hash,
        "clockwork: identical events but different trace hashes (seed {:#x})",
        config.seed
    );
    first_hash
}

/// Builds the seed list to sweep from `CLOCKWORK_SEED`, `CLOCKWORK_SEED_START`,
/// and `CLOCKWORK_SEEDS`.
///
/// - If `CLOCKWORK_SEED` is set, returns `[seed]`.
/// - Otherwise returns `start..(start + count)` using `CLOCKWORK_SEED_START`
///   (default `0`) and `CLOCKWORK_SEEDS` (default `default_count`).
pub fn seeds_from_env(default_count: u64) -> Vec<u64> {
    if let Some(seed) = seed_from_env() {
        return vec![seed];
    }
    let start = env_u64(SEED_START_ENV).unwrap_or(0);
    let count = env_u64(SEEDS_ENV).unwrap_or(default_count);
    (start..start.saturating_add(count)).collect()
}

fn env_u64(name: &str) -> Option<u64> {
    match env::var(name) {
        Ok(text) => Some(parse_seed(&text).unwrap_or_else(|| {
            panic!("clockwork: {name}={text:?} is not a valid u64 (use decimal or 0x-prefixed hex)")
        })),
        Err(VarError::NotPresent) => None,
        Err(VarError::NotUnicode(text)) => {
            panic!("clockwork: {name}={text:?} is not valid unicode")
        }
    }
}

/// Details of one failing seed in a [`SweepReport`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SweepFailure {
    /// The failing seed.
    pub seed: u64,
    /// Panic message captured from the test.
    pub message: String,
}

/// Summary of a multi-seed sweep returned by [`sweep_seeds`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Total seeds executed.
    pub total: usize,
    /// Number of seeds that passed.
    pub passed: usize,
    /// Failing seeds and their messages.
    pub failures: Vec<SweepFailure>,
}

impl SweepReport {
    /// Whether every swept seed passed.
    pub fn is_ok(&self) -> bool {
        self.failures.is_empty()
    }
}

impl fmt::Display for SweepReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "sweep summary: {}/{} passed, {} failed",
            self.passed,
            self.total,
            self.failures.len()
        )?;
        for fail in &self.failures {
            writeln!(
                f,
                "  seed {:#x}: {} (replay with {}={:#x})",
                fail.seed, fail.message, SEED_ENV, fail.seed
            )?;
        }
        Ok(())
    }
}

/// Runs `test` across every seed in `seeds`, collecting all failures instead of
/// stopping on the first one. Honours [`SEED_ENV`].
pub fn sweep_seeds<I, F>(seeds: I, mut test: F) -> SweepReport
where
    I: IntoIterator<Item = u64>,
    F: FnMut(u64),
{
    let list: Vec<u64> = match seed_from_env() {
        Some(seed) => vec![seed],
        None => seeds.into_iter().collect(),
    };
    let mut report = SweepReport {
        total: list.len(),
        passed: 0,
        failures: Vec::new(),
    };
    for seed in list {
        match panic::catch_unwind(AssertUnwindSafe(|| test(seed))) {
            Ok(()) => report.passed += 1,
            Err(payload) => {
                let message = payload
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                    .unwrap_or_else(|| "<non-string panic>".to_owned());
                report.failures.push(SweepFailure { seed, message });
            }
        }
    }
    report
}

/// Swarm-testing configuration profile generated deterministically per seed
/// (milestone 5).
///
/// Each seed independently enables/disables fault classes and randomizes their
/// intensity, increasing bug-finding diversity across seeds.
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmProfile {
    /// Seed that generated this profile.
    pub seed: u64,
    /// Randomized network configuration.
    pub net: NetConfig,
    /// Randomized disk configuration.
    pub disk: DiskConfig,
    /// Maximum clock offset magnitude (nanoseconds) for per-node skew.
    pub max_clock_offset_nanos: i64,
    /// Maximum clock drift magnitude (ppm) for per-node skew.
    pub max_clock_drift_ppm: i64,
}

impl SwarmProfile {
    /// Derives a deterministic swarm-testing profile from `seed`.
    pub fn for_seed(seed: u64) -> Self {
        let mut rng = DetRng::for_stream(seed, "swarm");

        let min_ms = rng.range(1..6);
        let max_ms = min_ms + rng.range(2..40);
        let tail_prob = if rng.chance(0.5) {
            rng.f64() * 0.2
        } else {
            0.0
        };
        let tail_ms = max_ms + rng.range(20..250);
        let drop_prob = if rng.chance(0.6) {
            rng.f64() * 0.25
        } else {
            0.0
        };
        let dup_prob = if rng.chance(0.5) {
            rng.f64() * 0.2
        } else {
            0.0
        };
        let fifo = rng.chance(0.3);
        let random_partitions = if rng.chance(0.5) {
            let interval_ms = rng.range(30..150);
            Some(
                PartitionSchedule::new(Duration::from_millis(interval_ms))
                    .partition_probability(0.15 + rng.f64() * 0.35)
                    .heal_probability(0.35 + rng.f64() * 0.45),
            )
        } else {
            None
        };

        let net = NetConfig::new()
            .latency(Duration::from_millis(min_ms), Duration::from_millis(max_ms))
            .tail_latency(tail_prob, Duration::from_millis(tail_ms))
            .drop_probability(drop_prob)
            .duplicate_probability(dup_prob)
            .fifo_per_link(fifo)
            .random_partitions(random_partitions);

        let disk = DiskConfig::new()
            .torn_write_probability(if rng.chance(0.6) {
                0.2 + rng.f64() * 0.6
            } else {
                0.0
            })
            .partial_sector_tear_probability(if rng.chance(0.5) {
                rng.f64() * 0.5
            } else {
                0.0
            })
            .unsynced_persist_probability(if rng.chance(0.4) {
                rng.f64() * 0.4
            } else {
                0.0
            })
            .fsync_fail_probability(if rng.chance(0.5) {
                rng.f64() * 0.2
            } else {
                0.0
            })
            .read_error_probability(if rng.chance(0.3) {
                rng.f64() * 0.1
            } else {
                0.0
            });

        let max_clock_offset_nanos = if rng.chance(0.6) {
            rng.range(1_000_000..50_000_000) as i64
        } else {
            0
        };
        let max_clock_drift_ppm = if rng.chance(0.6) {
            rng.range(100..5_000) as i64
        } else {
            0
        };

        Self {
            seed,
            net,
            disk,
            max_clock_offset_nanos,
            max_clock_drift_ppm,
        }
    }

    /// Deterministically derives a [`ClockSkew`] for `node` under this profile.
    pub fn clock_skew_for(&self, node: NodeId) -> ClockSkew {
        let mut rng = DetRng::for_stream(self.seed, &format!("swarm-clock-{}", node.as_u64()));
        let offset = if self.max_clock_offset_nanos > 0 {
            let mag = rng.range_inclusive(0..=self.max_clock_offset_nanos as u64) as i64;
            if rng.chance(0.5) { mag } else { -mag }
        } else {
            0
        };
        let drift = if self.max_clock_drift_ppm > 0 {
            let mag = rng.range_inclusive(0..=self.max_clock_drift_ppm as u64) as i64;
            if rng.chance(0.5) { mag } else { -mag }
        } else {
            0
        };
        ClockSkew::new(offset, drift)
    }
}

/// Error returned by [`liveness_phase`] when progress does not complete within
/// the allotted virtual deadline after faults are healed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LivenessError {
    /// The deadline that elapsed.
    pub deadline: Duration,
}

impl fmt::Display for LivenessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "liveness phase timed out after {:?} with faults healed",
            self.deadline
        )
    }
}

impl std::error::Error for LivenessError {}

/// Heals all partitions and disables network drops/partitions, then requires
/// `check` to complete within `deadline` of virtual time.
pub async fn liveness_phase<M, F, Fut, R>(
    network: &Network<M>,
    deadline: Duration,
    check: F,
) -> Result<R, LivenessError>
where
    M: Clone + 'static,
    F: FnOnce() -> Fut,
    Fut: Future<Output = R>,
{
    network.stop_partition_schedule();
    network.heal();
    let healthy = network
        .config()
        .drop_probability(0.0)
        .duplicate_probability(0.0)
        .random_partitions(None);
    network.set_config(healthy);
    time::timeout(deadline, check())
        .await
        .map_err(|_| LivenessError { deadline })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_decimal_and_hex_seeds() {
        assert_eq!(parse_seed("42"), Some(42));
        assert_eq!(parse_seed(" 0x2a "), Some(42));
        assert_eq!(parse_seed("0X2A"), Some(42));
        assert_eq!(parse_seed("1_000"), Some(1000));
        assert_eq!(parse_seed("0xffff_ffff_ffff_ffff"), Some(u64::MAX));
        assert_eq!(parse_seed(""), None);
        assert_eq!(parse_seed("0x"), None);
        assert_eq!(parse_seed("seed"), None);
        assert_eq!(parse_seed("-1"), None);
    }

    #[test]
    fn replay_hint_names_the_env_var() {
        assert_eq!(
            replay_hint(42),
            "clockwork: seed 0x2a failed; replay with CLOCKWORK_SEED=0x2a"
        );
    }
}
