//! Integration tests for the simulated disk (milestone 3).

use std::time::Duration;

use clockwork::disk::{Disk, DiskConfig, DiskError, DiskId};
use clockwork::harness::{check_determinism, check_seeds};
use clockwork::trace::{TraceEvent, fnv1a64};
use clockwork::{Config, Sim, spawn, time};

const WAL_SECTOR_SIZE: usize = 64;
const RECORD_SECTORS: usize = 2;
const RECORD_BYTES: usize = WAL_SECTOR_SIZE * RECORD_SECTORS;

fn encode_wal_record(seq: u64, fill: u8) -> Vec<u8> {
    let mut buf = vec![fill; RECORD_BYTES];
    buf[..8].copy_from_slice(&seq.to_le_bytes());
    let checksum = fnv1a64(&buf[..RECORD_BYTES - 8]);
    buf[RECORD_BYTES - 8..].copy_from_slice(&checksum.to_le_bytes());
    buf
}

enum WalSlot {
    Empty,
    Valid(u64),
    CorruptedOrTorn,
}

fn decode_wal_record(bytes: &[u8]) -> WalSlot {
    if bytes.iter().all(|&b| b == 0) {
        return WalSlot::Empty;
    }
    let seq = u64::from_le_bytes(bytes[..8].try_into().expect("8 bytes"));
    let stored = u64::from_le_bytes(bytes[RECORD_BYTES - 8..].try_into().expect("8 bytes"));
    let actual = fnv1a64(&bytes[..RECORD_BYTES - 8]);
    if stored == actual {
        WalSlot::Valid(seq)
    } else {
        WalSlot::CorruptedOrTorn
    }
}

#[test]
fn wal_workload_detects_torn_and_lost_writes_under_seed_sweep() {
    let mut saw_torn = false;
    let mut saw_lost = false;
    let mut saw_fsync_failure = false;

    check_seeds(0..40, |seed| {
        let mut outcome = None;
        let hash1 = check_determinism(Config::new(seed), |sim| {
            let res = sim
                .block_on(async {
                    let cfg = DiskConfig::new()
                        .geometry(WAL_SECTOR_SIZE, 128)
                        .torn_write_probability(0.5)
                        .partial_sector_tear_probability(0.5)
                        .unsynced_persist_probability(0.0)
                        .fsync_fail_probability(0.25);
                    let disk = Disk::new(DiskId::new(0), cfg);

                    let mut durable_seqs = Vec::new();
                    let mut pending_seqs = Vec::new();
                    let mut next_sector = 0u64;

                    for seq in 1..=8u64 {
                        let rec = encode_wal_record(seq, (seq as u8).wrapping_mul(17).max(1));
                        disk.write(next_sector, &rec).await.expect("write ok");
                        pending_seqs.push((next_sector, seq));
                        next_sector += RECORD_SECTORS as u64;

                        // Sync every other entry; crash on the unsynced ones.
                        if seq.is_multiple_of(2) {
                            match disk.fsync().await {
                                Ok(()) => {
                                    durable_seqs.append(&mut pending_seqs);
                                }
                                Err(DiskError::FsyncFailed) => {
                                    // Undefined whether pending entries survived.
                                    pending_seqs.clear();
                                }
                                Err(other) => panic!("unexpected fsync error: {other}"),
                            }
                        } else if seq == 5 || seq == 7 {
                            disk.crash();
                            break;
                        }
                    }

                    // Recover and inspect every written slot.
                    let mut found_torn = false;
                    let mut found_lost = false;
                    for &(sector, expected_seq) in &durable_seqs {
                        let bytes = disk
                            .read(sector, RECORD_SECTORS as u64)
                            .await
                            .expect("read ok");
                        match decode_wal_record(&bytes) {
                            WalSlot::Valid(s) => assert_eq!(s, expected_seq),
                            other => panic!(
                                "synced WAL seq {expected_seq} corrupted without bit flips: {}",
                                matches!(other, WalSlot::Empty)
                            ),
                        }
                    }

                    for slot in 0..(next_sector / RECORD_SECTORS as u64) {
                        let sector = slot * RECORD_SECTORS as u64;
                        let bytes = disk
                            .read(sector, RECORD_SECTORS as u64)
                            .await
                            .expect("read ok");
                        match decode_wal_record(&bytes) {
                            WalSlot::Empty => {
                                if !durable_seqs.iter().any(|&(s, _)| s == sector) {
                                    found_lost = true;
                                }
                            }
                            WalSlot::CorruptedOrTorn => found_torn = true,
                            WalSlot::Valid(_) => {}
                        }
                    }

                    (disk.stats(), found_torn, found_lost)
                })
                .expect("WAL run completes");
            outcome = Some(res);
        });

        let (stats, found_torn, found_lost) = outcome.expect("outcome set");
        let _ = hash1;
        if found_torn || stats.torn_crashes > 0 {
            saw_torn = true;
        }
        if found_lost || stats.lost_unsynced_sectors > 0 {
            saw_lost = true;
        }
        if stats.fsync_failures > 0 {
            saw_fsync_failure = true;
        }
    });

    assert!(saw_torn, "seed sweep must hit torn writes");
    assert!(saw_lost, "seed sweep must hit lost unsynced writes");
    assert!(saw_fsync_failure, "seed sweep must hit fsync failures");
}

#[test]
fn basic_disk_cache_fsync_crash_and_validation() {
    let mut sim = Sim::with_config(Config::new(42).record_trace(true));
    sim.block_on(async {
        let disk = Disk::new(
            DiskId::new(1),
            DiskConfig::new()
                .geometry(128, 16)
                .op_latency(Duration::from_millis(1), Duration::from_millis(2))
                .fsync_latency(Duration::from_millis(5), Duration::from_millis(5)),
        );

        // Unwritten sectors read as zeroes.
        assert_eq!(disk.read_sector(0).await.unwrap(), vec![0u8; 128]);

        // Unaligned & out-of-bounds checks.
        assert_eq!(
            disk.write(0, &[1u8; 10]).await,
            Err(DiskError::Unaligned {
                len: 10,
                sector_size: 128
            })
        );
        assert!(matches!(
            disk.read(16, 1).await,
            Err(DiskError::OutOfBounds { .. })
        ));

        // Write sector 0 and sync -> survives crash.
        let durable_data = vec![0xAAu8; 128];
        disk.write_sector(0, &durable_data).await.unwrap();
        assert_eq!(disk.dirty_sectors(), 1);
        assert_eq!(disk.read_sector(0).await.unwrap(), durable_data);
        disk.fsync().await.unwrap();
        assert_eq!(disk.dirty_sectors(), 0);

        // Write sector 1 without fsync -> lost on crash (default config).
        disk.write_sector(1, &[0xBBu8; 128]).await.unwrap();
        assert_eq!(disk.dirty_sectors(), 1);
        disk.crash();
        assert_eq!(disk.dirty_sectors(), 0);

        assert_eq!(disk.read_sector(0).await.unwrap(), durable_data);
        assert_eq!(disk.read_sector(1).await.unwrap(), vec![0u8; 128]);
    })
    .expect("sim completes");

    let events = sim.trace_events().expect("trace recorded");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::DiskWrite { .. }))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::DiskFsync { ok: true, .. }))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::DiskCrash { .. }))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::DiskRead { .. }))
    );
}

#[test]
fn partial_sector_tearing_and_fsync_failure_subset() {
    let mut sim = Sim::with_config(Config::new(9).record_trace(true));
    sim.block_on(async {
        let disk = Disk::new(
            DiskId::new(2),
            DiskConfig::new()
                .geometry(64, 32)
                .torn_write_probability(1.0)
                .partial_sector_tear_probability(1.0)
                .fsync_fail_probability(1.0),
        );

        // Baseline durable byte pattern 0x11 on sector 0.
        disk.set_config(disk.config().fsync_fail_probability(0.0));
        disk.write_sector(0, &[0x11u8; 64]).await.unwrap();
        disk.fsync().await.unwrap();

        // Now enable fsync failure and write 10 dirty sectors.
        disk.set_config(disk.config().fsync_fail_probability(1.0));
        for s in 1..=10 {
            disk.write_sector(s, &[s as u8; 64]).await.unwrap();
        }
        assert_eq!(disk.fsync().await, Err(DiskError::FsyncFailed));
        assert_eq!(disk.dirty_sectors(), 0);

        // Overwrite sector 0 with 0x22 and crash with guaranteed partial-sector tear.
        // Loop seeds/writes until keep > 0 if keep==0, or write 4 sectors so partial tear triggers.
        for s in 0..4 {
            disk.write_sector(s, &[0x22u8; 64]).await.unwrap();
        }
        disk.crash();
    })
    .expect("sim completes");

    let events = sim.trace_events().expect("trace recorded");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::DiskFsync { ok: false, .. }))
    );
    assert!(events.iter().any(|e| matches!(
        e,
        TraceEvent::DiskCrash {
            torn_byte: Some(_),
            ..
        }
    )));
}

#[test]
fn read_errors_bit_flips_and_in_flight_crash() {
    let mut sim = Sim::new(55);
    sim.block_on(async {
        let disk = Disk::new(
            DiskId::new(3),
            DiskConfig::new()
                .geometry(64, 16)
                .op_latency(Duration::from_millis(20), Duration::from_millis(20))
                .read_error_probability(1.0),
        );
        disk.write_sector(0, &[0xCCu8; 64]).await.unwrap();
        disk.fsync().await.unwrap();
        assert_eq!(
            disk.read_sector(0).await,
            Err(DiskError::IoError { sector: 0 })
        );

        // Clear read errors, inject bit flip via corrupt_sector, verify persisted flip.
        disk.set_config(disk.config().read_error_probability(0.0));
        disk.corrupt_sector(0).unwrap();
        let data = disk.read_sector(0).await.unwrap();
        assert_ne!(data, vec![0xCCu8; 64]);
        assert_eq!(disk.stats().bit_flips, 1);

        // In-flight write interrupted by crash fails with DiskError::Crashed and
        // leaves durable/volatile clean.
        let disk2 = disk.clone();
        let handle = spawn(async move { disk2.write_sector(2, &[0xEEu8; 64]).await });
        time::sleep(Duration::from_millis(5)).await;
        disk.crash();
        assert_eq!(handle.await.unwrap(), Err(DiskError::Crashed));
        assert_eq!(disk.read_sector(2).await.unwrap(), vec![0u8; 64]);
    })
    .expect("sim completes");
}
