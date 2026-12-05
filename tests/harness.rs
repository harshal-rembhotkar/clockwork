//! Integration tests for seed sweeps, swarm profiles, linearizability
//! checking, and liveness phases.

use std::time::Duration;

use clockwork::harness::{SwarmProfile, liveness_phase, sweep_seeds};
use clockwork::linearizability::{History, KvOp, KvRet, check_linearizability};
use clockwork::net::{NetConfig, Network, NodeId, PartitionSchedule};
use clockwork::{Sim, time};

#[test]
fn sweep_seeds_collects_failures_and_prints_replay_hints() {
    let report = sweep_seeds(0..10, |seed| {
        assert!(seed != 3 && seed != 7, "boom on {seed}");
    });
    assert!(!report.is_ok());
    assert_eq!(report.total, 10);
    assert_eq!(report.passed, 8);
    assert_eq!(report.failures.len(), 2);
    let text = report.to_string();
    assert!(text.contains("CLOCKWORK_SEED=0x3"));
    assert!(text.contains("CLOCKWORK_SEED=0x7"));
}

#[test]
fn swarm_profile_varies_across_seeds_and_replays_from_seed() {
    let a = SwarmProfile::for_seed(123);
    let b = SwarmProfile::for_seed(123);
    let c = SwarmProfile::for_seed(124);
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_eq!(
        a.clock_skew_for(NodeId::new(0)),
        b.clock_skew_for(NodeId::new(0))
    );
}

#[test]
fn liveness_phase_heals_partitions_and_enforces_deadline() {
    let mut sim = Sim::new(7);
    sim.block_on(async {
        let net = Network::<u64>::new(
            NetConfig::new()
                .latency(Duration::from_millis(5), Duration::from_millis(5))
                .drop_probability(1.0)
                .random_partitions(Some(PartitionSchedule::new(Duration::from_millis(10)))),
        );
        let a = net.register(NodeId::new(0));
        let mut b = net.register(NodeId::new(1));
        net.isolate(NodeId::new(1));

        // After liveness_phase heals network, delivery succeeds within 50ms.
        let val = liveness_phase(&net, Duration::from_millis(50), || async {
            a.send(NodeId::new(1), 42);
            b.recv().await.expect("delivered").1
        })
        .await
        .expect("liveness satisfied");
        assert_eq!(val, 42);

        // If condition never completes, liveness_phase times out cleanly.
        let err = liveness_phase(&net, Duration::from_millis(10), || async {
            time::sleep(Duration::from_secs(1)).await;
        })
        .await
        .expect_err("must fail liveness");
        assert_eq!(err.deadline, Duration::from_millis(10));
    })
    .expect("sim completes");
}

#[test]
fn linearizability_checker_handles_multi_key_and_cas() {
    let mut h: History<u64, u64> = History::new();
    let i0 = h.invoke(
        1,
        KvOp::Cas {
            key: 1u64,
            expected: None,
            new: 10u64,
        },
        time::Instant::from_nanos(0),
    );
    let i1 = h.invoke(
        2,
        KvOp::Cas {
            key: 1u64,
            expected: None,
            new: 20u64,
        },
        time::Instant::from_nanos(1),
    );
    h.complete(i0, KvRet::CasResult(true), time::Instant::from_nanos(5));
    h.complete(i1, KvRet::CasResult(false), time::Instant::from_nanos(6));
    assert!(check_linearizability(&h).is_ok());

    // Two concurrent CAS from None->X cannot both succeed.
    let mut bad = History::new();
    let a = bad.invoke(
        1,
        KvOp::Cas {
            key: 1u64,
            expected: None,
            new: 10u64,
        },
        time::Instant::from_nanos(0),
    );
    let b = bad.invoke(
        2,
        KvOp::Cas {
            key: 1u64,
            expected: None,
            new: 20u64,
        },
        time::Instant::from_nanos(1),
    );
    bad.complete(a, KvRet::CasResult(true), time::Instant::from_nanos(5));
    bad.complete(b, KvRet::CasResult(true), time::Instant::from_nanos(6));
    assert!(check_linearizability(&bad).is_err());

    // Exhausting an explicit search budget fails cleanly instead of hanging.
    let err = clockwork::linearizability::check_linearizability_with_budget(&h, 1)
        .expect_err("budget of 1 state must exhaust on 2-op history");
    assert!(err.message.contains("budget"));
}

#[test]
#[should_panic(expected = "already completed")]
fn history_rejects_double_completion() {
    let mut h: History<u64, u64> = History::new();
    let id = h.invoke(1, KvOp::Get { key: 1u64 }, time::Instant::from_nanos(0));
    h.complete(id, KvRet::Value(None), time::Instant::from_nanos(1));
    h.complete(id, KvRet::Value(None), time::Instant::from_nanos(2));
}
