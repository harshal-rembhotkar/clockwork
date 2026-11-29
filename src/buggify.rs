//! FoundationDB-style `buggify!()` fault points and fault-point coverage
//! reporting (milestones 4 and 7).
//!
//! Each call site is deterministically enabled or disabled once per simulation
//! seed (drawn from the `"buggify"` RNG stream). When enabled, each evaluation
//! fires with the site's probability, emitting `TraceEvent::Buggify`.

use std::collections::BTreeMap;
use std::fmt;

use crate::context;
use crate::rng::DetRng;

/// Default probability that a fault point is enabled for a given seed.
pub const DEFAULT_ENABLE_PROBABILITY: f64 = 0.25;

/// Default probability that an enabled fault point fires on each hit.
pub const DEFAULT_FIRE_PROBABILITY: f64 = 0.05;

/// Per-site fault-point statistics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FaultPointStats {
    /// Whether this site was enabled in the seed (or in any merged run).
    pub enabled: bool,
    /// Number of times this site was evaluated.
    pub evaluated: u64,
    /// Number of times this site fired (`true`).
    pub fired: u64,
}

/// Fault-point coverage summary for one or more simulation runs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BuggifyReport {
    /// Coverage map keyed by deterministic site identifier.
    pub sites: BTreeMap<String, FaultPointStats>,
}

impl BuggifyReport {
    /// Merges another run's report into `self` (useful across seed sweeps).
    pub fn merge(&mut self, other: &BuggifyReport) {
        for (site, stats) in &other.sites {
            let entry = self.sites.entry(site.clone()).or_default();
            entry.enabled |= stats.enabled;
            entry.evaluated += stats.evaluated;
            entry.fired += stats.fired;
        }
    }

    /// Number of distinct fault points observed.
    pub fn total_sites(&self) -> usize {
        self.sites.len()
    }

    /// Number of distinct fault points that fired at least once.
    pub fn fired_sites(&self) -> usize {
        self.sites.values().filter(|s| s.fired > 0).count()
    }

    /// Fraction (`0.0..=1.0`) of observed fault points that fired at least once.
    pub fn coverage_ratio(&self) -> f64 {
        if self.sites.is_empty() {
            1.0
        } else {
            self.fired_sites() as f64 / self.sites.len() as f64
        }
    }
}

impl fmt::Display for BuggifyReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "buggify coverage: {}/{} sites fired ({:.1}%)",
            self.fired_sites(),
            self.total_sites(),
            self.coverage_ratio() * 100.0
        )?;
        for (site, stats) in &self.sites {
            writeln!(
                f,
                "  {site}: enabled={} evaluated={} fired={}",
                stats.enabled, stats.evaluated, stats.fired
            )?;
        }
        Ok(())
    }
}

/// Per-simulation buggify registry stored inside `runtime::Inner`.
pub(crate) struct BuggifyState {
    enable_probability: f64,
    sites: BTreeMap<String, FaultPointStats>,
}

impl BuggifyState {
    pub(crate) fn new(enable_probability: f64) -> Self {
        Self {
            enable_probability,
            sites: BTreeMap::new(),
        }
    }

    pub(crate) fn evaluate(&mut self, rng: &mut DetRng, site: &str, fire_prob: f64) -> bool {
        let enable_prob = self.enable_probability;
        let entry = self
            .sites
            .entry(site.to_owned())
            .or_insert_with(|| FaultPointStats {
                enabled: rng.chance(enable_prob),
                evaluated: 0,
                fired: 0,
            });
        entry.evaluated += 1;
        if !entry.enabled {
            return false;
        }
        let fired = rng.chance(fire_prob);
        if fired {
            entry.fired += 1;
        }
        fired
    }

    pub(crate) fn report(&self) -> BuggifyReport {
        BuggifyReport {
            sites: self.sites.clone(),
        }
    }
}

/// Evaluates a named fault point inside the currently running simulation.
///
/// # Panics
///
/// Panics outside `Sim::block_on`.
pub fn check(site: &str, fire_probability: f64) -> bool {
    context::current().buggify_check(site, fire_probability)
}

/// FoundationDB-style deterministic fault injection point.
///
/// - `buggify!()` uses [`DEFAULT_FIRE_PROBABILITY`].
/// - `buggify!(prob)` uses an explicit fire probability when the site is enabled.
/// - `buggify!("label", prob)` uses an explicit site label and fire probability.
#[macro_export]
macro_rules! buggify {
    () => {
        $crate::buggify::check(
            concat!(file!(), ":", line!(), ":", column!()),
            $crate::buggify::DEFAULT_FIRE_PROBABILITY,
        )
    };
    ($prob:expr) => {
        $crate::buggify::check(concat!(file!(), ":", line!(), ":", column!()), $prob)
    };
    ($label:expr, $prob:expr) => {
        $crate::buggify::check($label, $prob)
    };
}
