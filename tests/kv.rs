//! Integration tests for milestone 6: reference replicated KV with linearizability
//! verification and planted-bug detection.

use std::time::Duration;

use clockwork::disk::DiskConfig;
use clockwork::harness::{check_determinism, check_seeds};
use clockwork::kv::{KvBugConfig, KvCluster};
use clockwork::linearizability::{History, KvOp, KvRet, check_linearizability};
use clockwork::net::{NetConfig, NodeId};
use clockwork::{Config, Sim, time};

fn run_kv_scenario(seed: u64, bugs: KvBugConfig) -> Result<(), String> {
    let mut sim = Sim::new(seed);
    sim.block_on(async move {
        let net_cfg = NetConfig::new().latency(Duration::from_millis(2), Duration::from_millis(8));
        let disk_cfg = DiskConfig::new()
            .op_latency(Duration::from_millis(1), Duration::from_millis(2))
            .fsync_latency(Duration::from_millis(2), Duration::from_millis(3));
        let kv = KvCluster::start(3, net_cfg, disk_cfg, bugs);
        let mut history = History::new();

        // 1. Write k=1 -> v=10 on initial primary (node-0).
        let p0 = kv.primary_for(0);
        let op0 = history.invoke(1, KvOp::Put { key: 1, value: 10 }, time::now());
        if kv
            .put_to(p0, 1, 10, Duration::from_millis(100))
            .await
            .is_ok()
        {
            history.complete(op0, KvRet::Ok, time::now());
        }

        // 2. Crash primary (node-0) and switch to view 1 (node-1).
        kv.kill_replica(p0);
        let t1 = kv.advance_view();
        let p1 = kv.primary_for(t1);
        time::sleep(Duration::from_millis(25)).await;

        // Read k=1 from new primary: if ack-before-fsync lost it, linearizability fails!
        let op1 = history.invoke(1, KvOp::Get { key: 1 }, time::now());
        if let Ok(v) = kv.get_from(p1, 1, Duration::from_millis(100)).await {
            history.complete(op1, KvRet::Value(v), time::now());
        }

        // 3. Restart node-0, write k=1 -> v=20 on primary p1, then partition p1 from {node-0, node-2}
        //    and advance to view 2 (node-2).
        kv.restart_replica(p0);
        time::sleep(Duration::from_millis(15)).await;

        let op2 = history.invoke(1, KvOp::Put { key: 1, value: 20 }, time::now());
        if kv
            .put_to(p1, 1, 20, Duration::from_millis(100))
            .await
            .is_ok()
        {
            history.complete(op2, KvRet::Ok, time::now());
        }

        // Partition old primary p1 from the majority {0, 2}, advance view on the majority
        // to term 2 (primary node-2) while p1 remains unaware of the view change.
        kv.cluster()
            .network()
            .partition(&[p1], &[NodeId::new(0), NodeId::new(2)]);
        let t2 = kv.advance_view_on(&[NodeId::new(0), NodeId::new(2)]);
        let p2 = kv.primary_for(t2);
        time::sleep(Duration::from_millis(25)).await;

        // Write k=1 -> v=30 on new primary p2.
        let op3 = history.invoke(2, KvOp::Put { key: 1, value: 30 }, time::now());
        if kv
            .put_to(p2, 1, 30, Duration::from_millis(100))
            .await
            .is_ok()
        {
            history.complete(op3, KvRet::Ok, time::now());
        }

        // Attempt a read from partitioned old primary p1:
        // - Healthy KV times out / fails quorum read-check (safe!).
        // - Stale-read bug returns stale v=20 -> caught by linearizability checker!
        let op4 = history.invoke(3, KvOp::Get { key: 1 }, time::now());
        if let Ok(v) = kv.get_from(p1, 1, Duration::from_millis(60)).await {
            history.complete(op4, KvRet::Value(v), time::now());
        }

        // Heal and verify latest value on p2.
        kv.cluster().network().heal();
        let op5 = history.invoke(4, KvOp::Get { key: 1 }, time::now());
        if let Ok(v) = kv.get_from(p2, 1, Duration::from_millis(100)).await {
            history.complete(op5, KvRet::Value(v), time::now());
        }

        check_linearizability(&history).map_err(|e| e.message)
    })
    .expect("simulation completes")
}

#[test]
fn healthy_replicated_kv_is_linearizable_and_deterministic_across_seeds() {
    let bugs = KvBugConfig::from_features();
    if bugs.ack_before_fsync || bugs.stale_read {
        // When a planted bug feature is enabled, linearizability is expected to fail.
        assert!(run_kv_scenario(0, bugs).is_err());
        return;
    }

    check_seeds(0..20, |seed| {
        assert_eq!(run_kv_scenario(seed, bugs), Ok(()));
    });
    check_determinism(Config::new(0x1234), |sim| {
        let _ = sim.block_on(async {
            let kv = KvCluster::start(
                3,
                NetConfig::new(),
                DiskConfig::new(),
                KvBugConfig::default(),
            );
            let p0 = kv.primary_for(0);
            let _ = kv.put_to(p0, 7, 77, Duration::from_millis(100)).await;
            let val = kv.get_from(p0, 7, Duration::from_millis(100)).await;
            assert_eq!(val, Ok(Some(77)));
        });
    });
}

#[test]
fn planted_bug_ack_before_fsync_is_caught_on_pinned_seed() {
    let bugs = KvBugConfig {
        ack_before_fsync: true,
        stale_read: false,
    };
    let err =
        run_kv_scenario(0x0, bugs).expect_err("ack-before-fsync must violate linearizability");
    assert!(err.contains("not linearizable"));
}

#[test]
fn planted_bug_stale_read_is_caught_on_pinned_seed() {
    let bugs = KvBugConfig {
        ack_before_fsync: false,
        stale_read: true,
    };
    let err = run_kv_scenario(0x0, bugs).expect_err("stale-read must violate linearizability");
    assert!(err.contains("not linearizable"));
}
