//! Failure shrinking: minimise the fault schedule and step budget needed to
//! reproduce a failing seed (milestone 7).

use crate::disk::DiskConfig;
use crate::net::NetConfig;

/// Toggleable fault classes used during delta-debugging shrinking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FaultMask {
    /// Enable network packet drops.
    pub net_drop: bool,
    /// Enable network packet duplication.
    pub net_duplicate: bool,
    /// Enable network partitions.
    pub net_partition: bool,
    /// Enable disk torn writes on crash.
    pub disk_tear: bool,
    /// Enable disk `fsync` failures.
    pub disk_fsync_fail: bool,
    /// Enable node kills/crashes.
    pub node_crash: bool,
}

impl FaultMask {
    /// All fault classes enabled.
    pub const ALL: Self = Self {
        net_drop: true,
        net_duplicate: true,
        net_partition: true,
        disk_tear: true,
        disk_fsync_fail: true,
        node_crash: true,
    };

    /// All fault classes disabled.
    pub const NONE: Self = Self {
        net_drop: false,
        net_duplicate: false,
        net_partition: false,
        disk_tear: false,
        disk_fsync_fail: false,
        node_crash: false,
    };

    /// Number of enabled fault classes.
    pub fn enabled_count(&self) -> usize {
        usize::from(self.net_drop)
            + usize::from(self.net_duplicate)
            + usize::from(self.net_partition)
            + usize::from(self.disk_tear)
            + usize::from(self.disk_fsync_fail)
            + usize::from(self.node_crash)
    }

    /// Filters a [`NetConfig`] according to this mask.
    pub fn apply_net(&self, mut cfg: NetConfig) -> NetConfig {
        if !self.net_drop {
            cfg.drop_probability = 0.0;
        }
        if !self.net_duplicate {
            cfg.duplicate_probability = 0.0;
        }
        if !self.net_partition {
            cfg.random_partitions = None;
        }
        cfg
    }

    /// Filters a [`DiskConfig`] according to this mask.
    pub fn apply_disk(&self, mut cfg: DiskConfig) -> DiskConfig {
        if !self.disk_tear {
            cfg.torn_write_probability = 0.0;
            cfg.partial_sector_tear_probability = 0.0;
        }
        if !self.disk_fsync_fail {
            cfg.fsync_fail_probability = 0.0;
        }
        cfg
    }
}

/// Output of [`shrink_failure`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShrinkResult {
    /// The failing seed.
    pub seed: u64,
    /// Minimal `max_steps` budget that still reproduces the failure.
    pub min_steps: u64,
    /// Minimal subset of fault classes that still reproduces the failure.
    pub minimal_faults: FaultMask,
    /// Total predicate evaluations performed while shrinking.
    pub evaluations: usize,
}

/// Shrinks a reproducing failure by:
/// 1. Delta-debugging `initial_faults` to disable every unnecessary fault class.
/// 2. Binary-searching `max_steps` in `1..=initial_max_steps` to find the
///    smallest poll budget that still reproduces the failure.
///
/// `reproduces(seed, max_steps, mask)` must return `true` when the failure
/// reproduces under those parameters.
pub fn shrink_failure<F>(
    seed: u64,
    initial_max_steps: u64,
    initial_faults: FaultMask,
    mut reproduces: F,
) -> ShrinkResult
where
    F: FnMut(u64, u64, FaultMask) -> bool,
{
    let mut evaluations = 0usize;
    let mut eval = |steps: u64, mask: FaultMask| -> bool {
        evaluations += 1;
        reproduces(seed, steps, mask)
    };

    // 1. Greedy fault-class minimization.
    let mut faults = initial_faults;
    let disable_order: [fn(&mut FaultMask) -> bool; 6] = [
        |m| std::mem::replace(&mut m.net_drop, false),
        |m| std::mem::replace(&mut m.net_duplicate, false),
        |m| std::mem::replace(&mut m.net_partition, false),
        |m| std::mem::replace(&mut m.disk_tear, false),
        |m| std::mem::replace(&mut m.disk_fsync_fail, false),
        |m| std::mem::replace(&mut m.node_crash, false),
    ];
    for toggle in disable_order {
        let mut candidate = faults;
        if toggle(&mut candidate) && eval(initial_max_steps, candidate) {
            faults = candidate;
        }
    }

    // 2. Binary search step budget in 1..=initial_max_steps.
    let mut lo = 1u64;
    let mut hi = initial_max_steps.max(1);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if eval(mid, faults) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }

    ShrinkResult {
        seed,
        min_steps: hi,
        minimal_faults: faults,
        evaluations,
    }
}
