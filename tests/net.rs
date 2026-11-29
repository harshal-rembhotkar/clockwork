//! Integration tests for the simulated network (milestone 2).

use std::time::Duration;

use clockwork::harness::{check_determinism, check_seeds};
use clockwork::net::{DropReason, NetConfig, Network, NodeId, PartitionSchedule};
use clockwork::trace::TraceEvent;
use clockwork::{Config, Sim, spawn, time};

#[test]
fn ping_pong_and_broadcast_replay_under_all_faults() {
    fn run_workload(seed: u64) -> (clockwork::net::NetStats, u64) {
        let mut out_stats = None;
        let hash = check_determinism(Config::new(seed), |sim| {
            let stats = sim
                .block_on(async {
                    let cfg = NetConfig::new()
                        .latency(Duration::from_millis(1), Duration::from_millis(25))
                        .tail_latency(0.15, Duration::from_millis(120))
                        .drop_probability(0.15)
                        .duplicate_probability(0.15)
                        .fifo_per_link(false)
                        .random_partitions(Some(
                            PartitionSchedule::new(Duration::from_millis(40))
                                .partition_probability(0.4)
                                .heal_probability(0.6),
                        ));
                    let net = Network::new(cfg);

                    // Ping-pong pair (nodes 0 and 1) plus 3 broadcast peers (nodes 2..5).
                    let mut a = net.register(NodeId::new(0));
                    let mut b = net.register(NodeId::new(1));
                    let mut peers: Vec<_> = (2..5).map(|i| net.register(NodeId::new(i))).collect();

                    let ponger = spawn(async move {
                        while let Some((from, n)) = b.recv().await {
                            b.send(from, n + 1);
                        }
                    });

                    let mut broadcasters = Vec::new();
                    let peer_ids: Vec<NodeId> = peers.iter().map(|e| e.id()).collect();
                    for mut ep in peers.drain(..) {
                        let targets = peer_ids.clone();
                        broadcasters.push(spawn(async move {
                            let my_id = ep.id();
                            for round in 0..4u64 {
                                for &to in &targets {
                                    if to != my_id {
                                        ep.send(to, round);
                                    }
                                }
                                time::sleep(Duration::from_millis(15)).await;
                                while ep.try_recv().is_ok() {}
                            }
                        }));
                    }

                    // Ping-pong driver with retry timeout so drops/partitions make progress.
                    let mut acked = 0u64;
                    for seq in 0..8u64 {
                        a.send(NodeId::new(1), seq);
                        if let Ok(Some((_, _))) =
                            time::timeout(Duration::from_millis(60), a.recv()).await
                        {
                            acked += 1;
                        }
                    }
                    let _ = acked;

                    for h in broadcasters {
                        h.await.expect("broadcaster done");
                    }
                    ponger.abort();
                    net.stop_partition_schedule();
                    net.stats()
                })
                .expect("workload completes");
            out_stats = Some(stats);
        });
        (out_stats.expect("stats recorded"), hash)
    }

    let mut total_sent = 0;
    let mut total_delivered = 0;
    let mut total_dropped_fault = 0;
    let mut total_dropped_partition = 0;
    let mut total_duplicated = 0;

    check_seeds(0..30, |seed| {
        let (stats1, hash1) = run_workload(seed);
        let (stats2, hash2) = run_workload(seed);
        assert_eq!(stats1, stats2);
        assert_eq!(hash1, hash2);

        total_sent += stats1.sent;
        total_delivered += stats1.delivered;
        total_dropped_fault += stats1.dropped_fault;
        total_dropped_partition += stats1.dropped_partition;
        total_duplicated += stats1.duplicated;
    });

    assert!(total_sent > 0);
    assert!(total_delivered > 0);
    assert!(total_dropped_fault > 0);
    assert!(total_dropped_partition > 0);
    assert!(total_duplicated > 0);
}

#[test]
fn reordering_occurs_when_fifo_off_and_is_prevented_when_fifo_on() {
    fn recv_order(seed: u64, fifo: bool) -> Vec<u64> {
        let mut sim = Sim::new(seed);
        sim.block_on(async move {
            let net = Network::new(
                NetConfig::new()
                    .latency(Duration::from_millis(1), Duration::from_millis(100))
                    .fifo_per_link(fifo),
            );
            let a = net.register(NodeId::new(0));
            let mut b = net.register(NodeId::new(1));

            for seq in 0..20u64 {
                a.send(NodeId::new(1), seq);
            }

            let mut got = Vec::new();
            for _ in 0..20 {
                let (_, v) = b.recv().await.expect("packet arrives");
                got.push(v);
            }
            got
        })
        .expect("sim completes")
    }

    let expected: Vec<u64> = (0..20).collect();
    let mut saw_reordered = false;
    for seed in 0..20 {
        assert_eq!(recv_order(seed, true), expected, "fifo violated");
        if recv_order(seed, false) != expected {
            saw_reordered = true;
        }
    }
    assert!(
        saw_reordered,
        "expected reordering when fifo_per_link=false"
    );
}

#[test]
fn partitions_isolate_heal_no_route_and_closed_behave_as_expected() {
    let mut sim = Sim::with_config(Config::new(7).record_trace(true));
    let stats = sim
        .block_on(async {
            let net = Network::new(
                NetConfig::new().latency(Duration::from_millis(10), Duration::from_millis(10)),
            );
            let n0 = net.register(NodeId::new(0));
            let mut n1 = net.register(NodeId::new(1));
            let mut n2 = net.register(NodeId::new(2));

            // Partition {0} from {1}.
            net.partition(&[NodeId::new(0)], &[NodeId::new(1)]);
            assert!(net.is_partitioned(NodeId::new(0), NodeId::new(1)));
            assert!(!net.is_partitioned(NodeId::new(0), NodeId::new(2)));

            n0.send(NodeId::new(1), "blocked");
            n0.send(NodeId::new(2), "allowed");
            assert_eq!(n2.recv().await, Some((NodeId::new(0), "allowed")));
            assert!(n1.try_recv().is_err());

            // Partition mid-flight: send while connected, then isolate before delivery.
            net.heal();
            n0.send(NodeId::new(1), "in-flight-dropped");
            time::sleep(Duration::from_millis(2)).await;
            net.isolate(NodeId::new(1));
            time::sleep(Duration::from_millis(15)).await;
            assert!(n1.try_recv().is_err());

            // Heal restores communication.
            net.heal();
            n0.send(NodeId::new(1), "after-heal");
            assert_eq!(n1.recv().await, Some((NodeId::new(0), "after-heal")));

            // Unknown recipient -> NoRoute.
            n0.send(NodeId::new(99), "missing");

            // Closed receiver -> Closed on delivery.
            drop(n2);
            n0.send(NodeId::new(2), "closed-rx");
            time::sleep(Duration::from_millis(20)).await;

            net.stats()
        })
        .expect("sim completes");

    assert_eq!(stats.dropped_partition, 2);
    assert_eq!(stats.dropped_no_route, 1);
    assert_eq!(stats.dropped_closed, 1);
    assert_eq!(stats.delivered, 2);

    let events = sim.trace_events().expect("trace recorded");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::NetSend { .. }))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::NetDeliver { .. }))
    );
    assert!(events.iter().any(|e| matches!(
        e,
        TraceEvent::NetDrop {
            reason: DropReason::Partition,
            ..
        }
    )));
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::NetPartition { .. }))
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, TraceEvent::NetHeal { .. }))
    );
}
