//! Integration tests for milestone 7: trace dump/diff and failure shrinking.

use std::env;
use std::fs;
use std::time::Duration;

use clockwork::shrink::{FaultMask, shrink_failure};
use clockwork::trace::{diff_trace_files, write_trace_file};
use clockwork::{Config, Sim, time, trace};

#[test]
fn trace_dump_and_diff_detects_first_divergent_line() {
    let run = |msg: &'static str| {
        let mut sim = Sim::with_config(Config::new(42).record_trace(true));
        sim.block_on(async move {
            time::sleep(Duration::from_millis(5)).await;
            trace::record(msg);
        })
        .expect("completes");
        sim.trace_events().expect("recorded")
    };

    let events_a = run("alpha");
    let events_b = run("alpha");
    let events_c = run("beta");

    let dir = env::temp_dir();
    let p_a = dir.join("clockwork_test_trace_a.log");
    let p_b = dir.join("clockwork_test_trace_b.log");
    let p_c = dir.join("clockwork_test_trace_c.log");

    write_trace_file(&p_a, &events_a).expect("write a");
    write_trace_file(&p_b, &events_b).expect("write b");
    write_trace_file(&p_c, &events_c).expect("write c");

    assert_eq!(diff_trace_files(&p_a, &p_b).expect("diff ab"), None);
    let div = diff_trace_files(&p_a, &p_c)
        .expect("diff ac")
        .expect("must diverge");
    assert!(div.left.as_deref().unwrap_or("").contains("alpha"));
    assert!(div.right.as_deref().unwrap_or("").contains("beta"));

    let _ = fs::remove_file(&p_a);
    let _ = fs::remove_file(&p_b);
    let _ = fs::remove_file(&p_c);
}

#[test]
fn shrink_failure_minimizes_faults_and_steps() {
    // Synthetic failure that only requires `disk_tear` and at least 37 steps.
    let result = shrink_failure(0xdead, 1000, FaultMask::ALL, |_seed, steps, mask| {
        mask.disk_tear && steps >= 37
    });

    assert_eq!(result.seed, 0xdead);
    assert_eq!(result.min_steps, 37);
    assert!(result.minimal_faults.disk_tear);
    assert_eq!(result.minimal_faults.enabled_count(), 1);
}
