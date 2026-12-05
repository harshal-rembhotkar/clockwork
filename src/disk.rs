//! Simulated block disk with volatile write cache and fault injection.
//!
//! Built on the deterministic core (`time::sleep`, `TraceEvent`, and the `"disk"`
//! RNG stream). A [`Disk`] separates a **durable** sector image from a
//! **volatile** write cache:
//!
//! - `write` places sectors into the volatile cache after simulated latency.
//! - `fsync` flushes the volatile cache to the durable image—or fails with
//!   [`DiskError::FsyncFailed`], leaving an undefined random subset of dirty
//!   sectors persisted.
//! - `crash` simulates sudden power loss: unsynced writes are lost, applied,
//!   or **torn** (a random subset/prefix of dirty sectors persisted, with
//!   optional partial-sector byte tearing).
//! - `read` serves from the volatile cache when present, else from the durable
//!   image, optionally injecting read errors or latent bit-flip corruption.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;

use crate::rng::DetRng;
use crate::time;
use crate::trace::TraceEvent;
use crate::{Handle, context};

/// Identifies a simulated disk in trace events.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DiskId(u64);

impl DiskId {
    /// Creates a disk id from a raw integer.
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// Returns the raw integer id.
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for DiskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "disk-{}", self.0)
    }
}

/// Errors returned by [`Disk`] operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DiskError {
    /// Sector index exceeded [`DiskConfig::sector_count`].
    OutOfBounds {
        /// First invalid sector index.
        sector: u64,
        /// Configured total sectors.
        sector_count: u64,
    },
    /// Buffer length was not an exact multiple of [`DiskConfig::sector_size`].
    Unaligned {
        /// Provided buffer byte length.
        len: usize,
        /// Configured sector byte size.
        sector_size: usize,
    },
    /// `fsync` failed; the durable state of previously dirty sectors is undefined.
    FsyncFailed,
    /// `read` failed due to simulated I/O error injection.
    IoError {
        /// Sector where the read error occurred.
        sector: u64,
    },
    /// The disk crashed while this operation was in flight.
    Crashed,
}

impl fmt::Display for DiskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DiskError::OutOfBounds {
                sector,
                sector_count,
            } => write!(
                f,
                "disk sector {sector} out of bounds (sector_count={sector_count})"
            ),
            DiskError::Unaligned { len, sector_size } => write!(
                f,
                "unaligned disk buffer length {len} (sector_size={sector_size})"
            ),
            DiskError::FsyncFailed => f.write_str("disk fsync failed"),
            DiskError::IoError { sector } => write!(f, "disk read I/O error at sector {sector}"),
            DiskError::Crashed => f.write_str("disk crashed during in-flight operation"),
        }
    }
}

impl std::error::Error for DiskError {}

/// Geometry, latency, and fault configuration for a [`Disk`].
#[derive(Clone, Debug, PartialEq)]
pub struct DiskConfig {
    /// Bytes per sector (default 4096).
    pub sector_size: usize,
    /// Total addressable sectors (default 1024 = 4 MiB).
    pub sector_count: u64,
    /// Minimum read/write operation latency.
    pub min_op_latency: Duration,
    /// Maximum read/write operation latency.
    pub max_op_latency: Duration,
    /// Minimum `fsync` latency.
    pub fsync_min_latency: Duration,
    /// Maximum `fsync` latency.
    pub fsync_max_latency: Duration,
    /// Probability that `fsync` fails with [`DiskError::FsyncFailed`].
    pub fsync_fail_probability: f64,
    /// Probability that `read` fails with [`DiskError::IoError`].
    pub read_error_probability: f64,
    /// Probability per read sector of a latent single-bit flip in durable data.
    pub bit_flip_probability: f64,
    /// Probability on [`Disk::crash`] that dirty sectors are torn (a random
    /// shuffled prefix is persisted).
    pub torn_write_probability: f64,
    /// When a crash tears writes and persists at least one sector, probability
    /// that the last persisted sector is torn mid-sector at a random byte offset.
    pub partial_sector_tear_probability: f64,
    /// When a crash does not tear, probability that all unsynced writes flush
    /// before power loss; otherwise all unsynced writes are lost.
    pub unsynced_persist_probability: f64,
}

impl Default for DiskConfig {
    fn default() -> Self {
        Self {
            sector_size: 4096,
            sector_count: 1024,
            min_op_latency: Duration::from_micros(100),
            max_op_latency: Duration::from_micros(500),
            fsync_min_latency: Duration::from_micros(500),
            fsync_max_latency: Duration::from_millis(2),
            fsync_fail_probability: 0.0,
            read_error_probability: 0.0,
            bit_flip_probability: 0.0,
            torn_write_probability: 0.0,
            partial_sector_tear_probability: 0.0,
            unsynced_persist_probability: 0.0,
        }
    }
}

impl DiskConfig {
    /// Default 4 KiB sector disk configuration with zero faults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets [`DiskConfig::sector_size`] and [`DiskConfig::sector_count`].
    ///
    /// # Panics
    ///
    /// Panics if `sector_size == 0`.
    pub fn geometry(mut self, sector_size: usize, sector_count: u64) -> Self {
        assert!(sector_size > 0, "clockwork: sector_size must be non-zero");
        self.sector_size = sector_size;
        self.sector_count = sector_count;
        self
    }

    /// Sets [`DiskConfig::min_op_latency`] and [`DiskConfig::max_op_latency`].
    ///
    /// # Panics
    ///
    /// Panics if `max < min`.
    pub fn op_latency(mut self, min: Duration, max: Duration) -> Self {
        assert!(
            max >= min,
            "clockwork: max_op_latency ({max:?}) must be >= min_op_latency ({min:?})"
        );
        self.min_op_latency = min;
        self.max_op_latency = max;
        self
    }

    /// Sets [`DiskConfig::fsync_min_latency`] and [`DiskConfig::fsync_max_latency`].
    ///
    /// # Panics
    ///
    /// Panics if `max < min`.
    pub fn fsync_latency(mut self, min: Duration, max: Duration) -> Self {
        assert!(
            max >= min,
            "clockwork: fsync_max_latency ({max:?}) must be >= fsync_min_latency ({min:?})"
        );
        self.fsync_min_latency = min;
        self.fsync_max_latency = max;
        self
    }

    /// Sets [`DiskConfig::fsync_fail_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn fsync_fail_probability(mut self, probability: f64) -> Self {
        assert_disk_probability("fsync_fail_probability", probability);
        self.fsync_fail_probability = probability;
        self
    }

    /// Sets [`DiskConfig::read_error_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn read_error_probability(mut self, probability: f64) -> Self {
        assert_disk_probability("read_error_probability", probability);
        self.read_error_probability = probability;
        self
    }

    /// Sets [`DiskConfig::bit_flip_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn bit_flip_probability(mut self, probability: f64) -> Self {
        assert_disk_probability("bit_flip_probability", probability);
        self.bit_flip_probability = probability;
        self
    }

    /// Sets [`DiskConfig::torn_write_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn torn_write_probability(mut self, probability: f64) -> Self {
        assert_disk_probability("torn_write_probability", probability);
        self.torn_write_probability = probability;
        self
    }

    /// Sets [`DiskConfig::partial_sector_tear_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn partial_sector_tear_probability(mut self, probability: f64) -> Self {
        assert_disk_probability("partial_sector_tear_probability", probability);
        self.partial_sector_tear_probability = probability;
        self
    }

    /// Sets [`DiskConfig::unsynced_persist_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn unsynced_persist_probability(mut self, probability: f64) -> Self {
        assert_disk_probability("unsynced_persist_probability", probability);
        self.unsynced_persist_probability = probability;
        self
    }
}

fn assert_disk_probability(name: &str, probability: f64) {
    assert!(
        (0.0..=1.0).contains(&probability),
        "clockwork: {name} must be in 0.0..=1.0, got {probability}"
    );
}

/// Counters of operations and faults on a [`Disk`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskStats {
    /// Successful `read` operations.
    pub reads: u64,
    /// Successful `write` operations.
    pub writes: u64,
    /// Successful `fsync` operations.
    pub fsyncs: u64,
    /// Failed `fsync` operations.
    pub fsync_failures: u64,
    /// Failed `read` operations due to injected I/O errors.
    pub read_errors: u64,
    /// Latent bit flips injected into durable sectors.
    pub bit_flips: u64,
    /// Total `crash` calls.
    pub crashes: u64,
    /// Crashes that triggered a torn write.
    pub torn_crashes: u64,
    /// Unsynced sectors persisted to durable storage during crashes.
    pub persisted_unsynced_sectors: u64,
    /// Unsynced sectors lost during crashes.
    pub lost_unsynced_sectors: u64,
}

struct DiskInner {
    handle: Handle,
    id: DiskId,
    config: DiskConfig,
    durable: BTreeMap<u64, Vec<u8>>,
    volatile: BTreeMap<u64, Vec<u8>>,
    generation: u64,
    stats: DiskStats,
}

impl DiskInner {
    fn check_range(&self, start_sector: u64, sectors: u64) -> Result<(), DiskError> {
        let end = start_sector
            .checked_add(sectors)
            .ok_or(DiskError::OutOfBounds {
                sector: start_sector,
                sector_count: self.config.sector_count,
            })?;
        if end > self.config.sector_count {
            return Err(DiskError::OutOfBounds {
                sector: start_sector.max(self.config.sector_count),
                sector_count: self.config.sector_count,
            });
        }
        Ok(())
    }

    fn flip_random_bit(&mut self, sector: u64) -> (usize, u8) {
        let sector_size = self.config.sector_size;
        let (byte_offset, bit) = self.handle.with_disk_rng(|rng| {
            let byte_offset = rng.index(sector_size);
            let bit = rng.index(8) as u8;
            (byte_offset, bit)
        });
        let buf = self
            .durable
            .entry(sector)
            .or_insert_with(|| vec![0u8; sector_size]);
        buf[byte_offset] ^= 1u8 << bit;
        self.stats.bit_flips += 1;
        let at = self.handle.now();
        self.handle.record_event(TraceEvent::DiskCorrupt {
            at,
            disk: self.id,
            sector,
            byte_offset,
            bit,
        });
        (byte_offset, bit)
    }
}

/// A simulated sector-addressed disk with a volatile write cache.
///
/// Cheap to clone; clones refer to the same physical disk. `!Send` by design.
#[derive(Clone)]
pub struct Disk {
    inner: Rc<RefCell<DiskInner>>,
}

impl Disk {
    /// Creates a disk bound to the currently running simulation.
    ///
    /// # Panics
    ///
    /// Panics if called outside `Sim::block_on`, or if `config.sector_size == 0`.
    pub fn new(id: DiskId, config: DiskConfig) -> Self {
        Self::with_handle(context::current(), id, config)
    }

    /// Creates a disk bound to `handle` (can be called before `Sim::block_on`).
    ///
    /// # Panics
    ///
    /// Panics if `config.sector_size == 0`.
    pub fn with_handle(handle: Handle, id: DiskId, config: DiskConfig) -> Self {
        assert!(
            config.sector_size > 0,
            "clockwork: DiskConfig::sector_size must be non-zero"
        );
        Self {
            inner: Rc::new(RefCell::new(DiskInner {
                handle,
                id,
                config,
                durable: BTreeMap::new(),
                volatile: BTreeMap::new(),
                generation: 0,
                stats: DiskStats::default(),
            })),
        }
    }

    /// This disk's id.
    pub fn id(&self) -> DiskId {
        self.inner.borrow().id
    }

    /// Current configuration.
    pub fn config(&self) -> DiskConfig {
        self.inner.borrow().config.clone()
    }

    /// Replaces the disk configuration at runtime.
    ///
    /// # Panics
    ///
    /// Panics if `config.sector_size` differs from the disk's existing sector size.
    pub fn set_config(&self, config: DiskConfig) {
        let mut inner = self.inner.borrow_mut();
        assert_eq!(
            config.sector_size, inner.config.sector_size,
            "clockwork: cannot change Disk sector_size at runtime"
        );
        inner.config = config;
    }

    /// Operation and fault counters.
    pub fn stats(&self) -> DiskStats {
        self.inner.borrow().stats
    }

    /// Number of dirty sectors currently sitting in the volatile cache.
    pub fn dirty_sectors(&self) -> usize {
        self.inner.borrow().volatile.len()
    }

    /// Reads `num_sectors` starting at `start_sector`.
    ///
    /// Reads from the volatile write cache first, falling back to the durable
    /// image (zero-filled for never-written sectors). May fail with
    /// [`DiskError::IoError`] or exhibit latent bit-flip corruption.
    pub async fn read(&self, start_sector: u64, num_sectors: u64) -> Result<Vec<u8>, DiskError> {
        let (handle, latency, start_gen, sector_size) = {
            let inner = self.inner.borrow();
            inner.check_range(start_sector, num_sectors)?;
            let latency = inner.handle.with_disk_rng(|rng| {
                sample_duration(
                    rng,
                    inner.config.min_op_latency,
                    inner.config.max_op_latency,
                )
            });
            (
                inner.handle.clone(),
                latency,
                inner.generation,
                inner.config.sector_size,
            )
        };

        time::sleep(latency).await;

        let mut inner = self.inner.borrow_mut();
        if inner.generation != start_gen {
            return Err(DiskError::Crashed);
        }
        let now = handle.now();
        let read_err_prob = inner.config.read_error_probability;
        let bit_flip_prob = inner.config.bit_flip_probability;
        let mut out = Vec::with_capacity(num_sectors as usize * sector_size);

        for offset in 0..num_sectors {
            let sector = start_sector + offset;
            if handle.with_disk_rng(|rng| rng.chance(read_err_prob)) {
                inner.stats.read_errors += 1;
                handle.record_event(TraceEvent::DiskError {
                    at: now,
                    disk: inner.id,
                    sector,
                });
                return Err(DiskError::IoError { sector });
            }
            if let Some(cached) = inner.volatile.get(&sector) {
                out.extend_from_slice(cached);
                continue;
            }
            let flip = inner.durable.contains_key(&sector)
                && handle.with_disk_rng(|rng| rng.chance(bit_flip_prob));
            if flip {
                inner.flip_random_bit(sector);
            }
            match inner.durable.get(&sector) {
                Some(bytes) => out.extend_from_slice(bytes),
                None => out.resize(out.len() + sector_size, 0),
            }
        }

        inner.stats.reads += 1;
        handle.record_event(TraceEvent::DiskRead {
            at: now,
            disk: inner.id,
            start_sector,
            sectors: num_sectors,
        });
        Ok(out)
    }

    /// Convenience wrapper around [`Self::read`] for a single sector.
    pub async fn read_sector(&self, sector: u64) -> Result<Vec<u8>, DiskError> {
        self.read(sector, 1).await
    }

    /// Writes `data` starting at `start_sector` into the volatile write cache.
    pub async fn write(&self, start_sector: u64, data: &[u8]) -> Result<(), DiskError> {
        let (handle, latency, start_gen, sector_size, num_sectors) = {
            let inner = self.inner.borrow();
            let sector_size = inner.config.sector_size;
            if !data.len().is_multiple_of(sector_size) {
                return Err(DiskError::Unaligned {
                    len: data.len(),
                    sector_size,
                });
            }
            let num_sectors = (data.len() / sector_size) as u64;
            inner.check_range(start_sector, num_sectors)?;
            let latency = inner.handle.with_disk_rng(|rng| {
                sample_duration(
                    rng,
                    inner.config.min_op_latency,
                    inner.config.max_op_latency,
                )
            });
            (
                inner.handle.clone(),
                latency,
                inner.generation,
                sector_size,
                num_sectors,
            )
        };

        time::sleep(latency).await;

        let mut inner = self.inner.borrow_mut();
        if inner.generation != start_gen {
            return Err(DiskError::Crashed);
        }
        for (idx, chunk) in data.chunks_exact(sector_size).enumerate() {
            inner
                .volatile
                .insert(start_sector + idx as u64, chunk.to_vec());
        }
        inner.stats.writes += 1;
        let now = handle.now();
        handle.record_event(TraceEvent::DiskWrite {
            at: now,
            disk: inner.id,
            start_sector,
            sectors: num_sectors,
        });
        Ok(())
    }

    /// Convenience wrapper around [`Self::write`] for a single sector.
    pub async fn write_sector(&self, sector: u64, data: &[u8]) -> Result<(), DiskError> {
        self.write(sector, data).await
    }

    /// Flushes the volatile write cache to durable storage.
    ///
    /// On [`DiskError::FsyncFailed`], an arbitrary subset of dirty sectors may
    /// have been persisted while the rest are discarded from the cache.
    pub async fn fsync(&self) -> Result<(), DiskError> {
        let (handle, latency, start_gen) = {
            let inner = self.inner.borrow();
            let latency = inner.handle.with_disk_rng(|rng| {
                sample_duration(
                    rng,
                    inner.config.fsync_min_latency,
                    inner.config.fsync_max_latency,
                )
            });
            (inner.handle.clone(), latency, inner.generation)
        };

        time::sleep(latency).await;

        let mut inner = self.inner.borrow_mut();
        if inner.generation != start_gen {
            return Err(DiskError::Crashed);
        }
        let now = handle.now();
        let failed = handle.with_disk_rng(|rng| rng.chance(inner.config.fsync_fail_probability));
        let dirty = std::mem::take(&mut inner.volatile);
        if failed {
            for (sector, bytes) in dirty {
                if handle.with_disk_rng(|rng| rng.chance(0.5)) {
                    inner.durable.insert(sector, bytes);
                }
            }
            inner.stats.fsync_failures += 1;
            handle.record_event(TraceEvent::DiskFsync {
                at: now,
                disk: inner.id,
                ok: false,
            });
            return Err(DiskError::FsyncFailed);
        }

        for (sector, bytes) in dirty {
            inner.durable.insert(sector, bytes);
        }
        inner.stats.fsyncs += 1;
        handle.record_event(TraceEvent::DiskFsync {
            at: now,
            disk: inner.id,
            ok: true,
        });
        Ok(())
    }

    /// Simulates immediate power loss.
    ///
    /// Any unsynced writes in the volatile cache are resolved through the crash
    /// fault model (lost, applied, or torn—including optional partial-sector
    /// tearing), and any in-flight operations observe [`DiskError::Crashed`].
    pub fn crash(&self) {
        let mut inner = self.inner.borrow_mut();
        inner.generation += 1;
        inner.stats.crashes += 1;

        let handle = inner.handle.clone();
        let now = handle.now();
        let disk_id = inner.id;
        let sector_size = inner.config.sector_size;
        let dirty = std::mem::take(&mut inner.volatile);

        if dirty.is_empty() {
            handle.record_event(TraceEvent::DiskCrash {
                at: now,
                disk: disk_id,
                persisted_sectors: 0,
                lost_sectors: 0,
                torn_byte: None,
            });
            return;
        }

        let total = dirty.len() as u64;
        let mut persisted = 0u64;
        let mut torn_byte = None;

        let tear = handle.with_disk_rng(|rng| rng.chance(inner.config.torn_write_probability));
        if tear {
            inner.stats.torn_crashes += 1;
            let mut entries: Vec<(u64, Vec<u8>)> = dirty.into_iter().collect();
            let keep = handle.with_disk_rng(|rng| {
                rng.shuffle(&mut entries);
                rng.range_inclusive(0..=entries.len() as u64) as usize
            });
            let partial = keep > 0
                && sector_size > 1
                && handle
                    .with_disk_rng(|rng| rng.chance(inner.config.partial_sector_tear_probability));

            for (idx, (sector, bytes)) in entries.into_iter().take(keep).enumerate() {
                if partial && idx + 1 == keep {
                    let split =
                        handle.with_disk_rng(|rng| rng.range(1..sector_size as u64) as usize);
                    let mut mixed = inner
                        .durable
                        .get(&sector)
                        .cloned()
                        .unwrap_or_else(|| vec![0u8; sector_size]);
                    mixed[..split].copy_from_slice(&bytes[..split]);
                    inner.durable.insert(sector, mixed);
                    torn_byte = Some(split);
                } else {
                    inner.durable.insert(sector, bytes);
                }
                persisted += 1;
            }
        } else if handle.with_disk_rng(|rng| rng.chance(inner.config.unsynced_persist_probability))
        {
            for (sector, bytes) in dirty {
                inner.durable.insert(sector, bytes);
                persisted += 1;
            }
        }

        let lost = total - persisted;
        inner.stats.persisted_unsynced_sectors += persisted;
        inner.stats.lost_unsynced_sectors += lost;
        handle.record_event(TraceEvent::DiskCrash {
            at: now,
            disk: disk_id,
            persisted_sectors: persisted,
            lost_sectors: lost,
            torn_byte,
        });
    }

    /// Explicitly flips one random bit in `sector` of the durable image.
    ///
    /// # Errors
    ///
    /// Returns [`DiskError::OutOfBounds`] if `sector >= sector_count`.
    pub fn corrupt_sector(&self, sector: u64) -> Result<(), DiskError> {
        let mut inner = self.inner.borrow_mut();
        inner.check_range(sector, 1)?;
        inner.flip_random_bit(sector);
        Ok(())
    }
}

fn sample_duration(rng: &mut DetRng, min: Duration, max: Duration) -> Duration {
    let hi = max.max(min);
    if min < hi { rng.duration(min..hi) } else { min }
}

impl fmt::Debug for Disk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.inner.borrow();
        f.debug_struct("Disk")
            .field("id", &inner.id)
            .field("dirty_sectors", &inner.volatile.len())
            .field("durable_sectors", &inner.durable.len())
            .field("stats", &inner.stats)
            .finish_non_exhaustive()
    }
}
