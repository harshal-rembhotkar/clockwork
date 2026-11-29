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
use std::panic::{self, AssertUnwindSafe};

use crate::runtime::{Config, Sim};
use crate::trace::first_divergence;

/// Environment variable that pins `check_seeds` to a single seed.
pub const SEED_ENV: &str = "CLOCKWORK_SEED";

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
