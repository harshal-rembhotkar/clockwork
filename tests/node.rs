//! Integration tests for milestone 4: nodes, crash/restart, clock skew, and buggify.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use clockwork::buggify::BuggifyReport;
use clockwork::disk::DiskConfig;
use clockwork::harness::{check_determinism, check_seeds};
use clockwork::net::{NetConfig, NodeId};
use clockwork::node::{ClockSkew, Cluster, NodeConfig};
use clockwork::trace::fnv1a64;
use clockwork::{Config, Sim, buggify, spawn, time};

const COUNTER_SECTOR: usize = 64;

fn encode_counter(v: u64) -> [u8; COUNTER_SECTOR] {
    let mut buf = [0u8; COUNTER_SECTOR];
    buf[0..8].copy_from_slice(&v.to_le_bytes());
    let csum = fnv1a64(&buf[0..8]);
    buf[8..16].copy_from_slice(&csum.to_le_bytes());
    buf
}

fn decode_counter(buf: &[u8]) -> Option<u64> {
    let v = u64::from_le_bytes(buf[0..8].try_into().ok()?);
    let stored = u64::from_le_bytes(buf[8..16].try_into().ok()?);
    (stored == fnv1a64(&buf[0..8])).then_some(v)
}

#[derive(Clone, Debug)]
enum CounterMsg {
    Inc,
    Ack { value: u64 },
    Read,
    Val { value: u64 },
}

#[test]
fn crash_restart_loop_preserves_acknowledged_durable_counter() {
    check_seeds(0..25, |seed| {
        check_determinism(Config::new(seed), |sim| {
            sim.block_on(async {
                let cluster = Cluster::<CounterMsg>::new(
                    NetConfig::new().latency(Duration::from_millis(1), Duration::from_millis(5)),
                );
                let srv = NodeId::new(0);
                let cli = NodeId::new(1);

                let disk_cfg = DiskConfig::new()
                    .geometry(COUNTER_SECTOR, 8)
                    .torn_write_probability(0.5)
                    .partial_sector_tear_probability(0.5);
                cluster.add_node(srv, NodeConfig::new().disk(disk_cfg));
                cluster.add_node(cli, NodeConfig::new());

                let boot_server = |mut ctx: clockwork::node::NodeContext<CounterMsg>| async move {
                    // Recover highest valid durable counter from alternating ping-pong slots.
                    let disk = ctx.disk().clone();
                    let s0 = disk
                        .read_sector(0)
                        .await
                        .ok()
                        .and_then(|b| decode_counter(&b))
                        .unwrap_or(0);
                    let s1 = disk
                        .read_sector(1)
                        .await
                        .ok()
                        .and_then(|b| decode_counter(&b))
                        .unwrap_or(0);
                    let mut val = s0.max(s1);

                    // Spawn a child task to verify child tasks inherit NodeId and abort on kill.
                    let _child = spawn(async {
                        loop {
                            time::sleep(Duration::from_secs(10)).await;
                        }
                    });

                    while let Some((from, msg)) = ctx.endpoint().recv().await {
                        match msg {
                            CounterMsg::Inc => {
                                let next = val + 1;
                                let slot = next % 2;
                                if disk.write_sector(slot, &encode_counter(next)).await.is_ok()
                                    && disk.fsync().await.is_ok()
                                {
                                    val = next;
                                    ctx.sender().send(from, CounterMsg::Ack { value: val });
                                }
                            }
                            CounterMsg::Read => {
                                ctx.sender().send(from, CounterMsg::Val { value: val });
                            }
                            _ => {}
                        }
                    }
                };

                cluster.start(srv, boot_server);
                let acked_value = Rc::new(Cell::new(0u64));
                let acked_clone = Rc::clone(&acked_value);
                let cluster_cli = cluster.clone();

                let client_done = cluster.start(cli, move |mut ctx| async move {
                    for round in 0..6u64 {
                        ctx.sender().send(srv, CounterMsg::Inc);
                        if let Ok(Some((_, CounterMsg::Ack { value }))) =
                            time::timeout(Duration::from_millis(50), ctx.endpoint().recv()).await
                        {
                            acked_clone.set(value);
                        }

                        // Kill and restart server every 2 rounds.
                        if round.is_multiple_of(2) {
                            let aborted = cluster_cli.kill(srv);
                            assert!(aborted >= 2, "must abort root + child tasks");
                            cluster_cli.restart(srv, boot_server);
                            time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                    // Final read must be >= highest acknowledged value.
                    ctx.sender().send(srv, CounterMsg::Read);
                    let (_, msg) = time::timeout(Duration::from_millis(50), ctx.endpoint().recv())
                        .await
                        .expect("final read succeeds")
                        .expect("channel open");
                    match msg {
                        CounterMsg::Val { value } => {
                            assert!(
                                value >= acked_clone.get(),
                                "lost acknowledged counter write: got {value}, acked {}",
                                acked_clone.get()
                            );
                        }
                        other => panic!("unexpected msg: {other:?}"),
                    }
                });

                client_done.await.expect("client finishes");
                cluster.kill(srv);
            })
            .expect("sim completes");
        });
    });
}

#[test]
fn clock_skew_and_buggify_coverage_work_deterministically() {
    let mut merged = BuggifyReport::default();

    for seed in 0..40u64 {
        let mut sim = Sim::new(seed);
        sim.block_on(async {
            let cluster = Cluster::<()>::new(NetConfig::new());
            let fast = cluster.add_node(
                NodeId::new(0),
                NodeConfig::new().clock_skew(ClockSkew::new(5_000_000, 10_000)),
            );
            let slow = cluster.add_node(
                NodeId::new(1),
                NodeConfig::new().clock_skew(ClockSkew::new(-2_000_000, -10_000)),
            );

            time::sleep(Duration::from_secs(1)).await;
            assert!(cluster.node_now(fast) > time::now());
            assert!(cluster.node_now(slow) < time::now());

            for _ in 0..20 {
                let _ = buggify!("site-alpha", 0.5);
                let _ = buggify!(0.5);
            }
        })
        .expect("sim completes");
        merged.merge(&sim.buggify_report());
    }

    assert_eq!(merged.total_sites(), 2);
    assert_eq!(merged.fired_sites(), 2);
    assert!((merged.coverage_ratio() - 1.0).abs() < f64::EPSILON);
    assert!(merged.to_string().contains("buggify coverage: 2/2"));
}
