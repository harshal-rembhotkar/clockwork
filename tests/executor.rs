//! Integration tests for the executor, tasks, scheduling, and error handling.

use std::cell::Cell;
use std::panic::{self, AssertUnwindSafe};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use clockwork::{Config, JoinError, Scheduling, Sim, SimError, spawn, time, yield_now};

#[test]
fn spawns_non_send_futures_and_awaits_join_handles() {
    let mut sim = Sim::new(1);
    let result = sim
        .block_on(async {
            let shared = Rc::new(Cell::new(10));
            let s1 = Rc::clone(&shared);
            let s2 = Rc::clone(&shared);

            let h1 = spawn(async move {
                yield_now().await;
                s1.set(s1.get() + 5);
                1
            });
            let h2 = spawn(async move {
                s2.set(s2.get() * 2);
                2
            });

            let a = h1.await.expect("h1 finished");
            let b = h2.await.expect("h2 finished");
            (a + b, shared.get())
        })
        .expect("sim completes");

    assert_eq!(result.0, 3);
    assert!(result.1 == 25 || result.1 == 30);
}

#[test]
fn detached_task_runs_to_completion_and_persists_across_block_on() {
    let mut sim = Sim::new(42);
    let done = Rc::new(Cell::new(false));
    let done_clone = Rc::clone(&done);

    sim.block_on(async move {
        // Detached: JoinHandle is dropped immediately.
        drop(spawn(async move {
            time::sleep(Duration::from_secs(10)).await;
            done_clone.set(true);
        }));
    })
    .expect("root finishes immediately");

    // Background task is still parked because root returned at t=0.
    assert!(!done.get());
    assert_eq!(sim.now(), time::Instant::ZERO);

    sim.block_on(async {
        time::sleep(Duration::from_secs(10)).await;
    })
    .expect("second block_on advances clock");

    assert!(done.get());
}

#[test]
fn abort_cancels_task_and_drops_future() {
    struct DropFlag(Rc<Cell<bool>>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    let mut sim = Sim::new(7);
    let dropped = Rc::new(Cell::new(false));
    let dropped_in_task = Rc::clone(&dropped);

    let join_res = sim
        .block_on(async move {
            let handle = spawn(async move {
                let _flag = DropFlag(dropped_in_task);
                time::sleep(Duration::from_secs(100)).await;
                42
            });
            // Let the spawned task get polled once and register its timer.
            yield_now().await;
            assert!(!handle.is_finished());
            handle.abort();
            assert!(handle.is_finished());
            assert!(dropped.get(), "aborted future must be dropped promptly");
            handle.await
        })
        .expect("sim finishes");

    assert_eq!(join_res, Err(JoinError::Cancelled));
    assert_eq!(sim.handle().pending_timers(), 0);
}

#[test]
fn self_abort_stops_task_and_cancels_join_handle() {
    let mut sim = Sim::new(11);
    let reached_after_abort = Rc::new(Cell::new(false));
    let flag = Rc::clone(&reached_after_abort);

    let res = sim
        .block_on(async move {
            let h_slot: Rc<Cell<Option<clockwork::TaskId>>> = Rc::new(Cell::new(None));
            let h_slot2 = Rc::clone(&h_slot);
            let sim_handle = clockwork::Handle::current();

            let jh = spawn(async move {
                let my_id = h_slot2.get().expect("id set");
                sim_handle.abort(my_id);
                yield_now().await;
                flag.set(true);
            });
            h_slot.set(Some(jh.id()));
            jh.await
        })
        .expect("sim finishes");

    assert_eq!(res, Err(JoinError::Cancelled));
    assert!(!reached_after_abort.get());
}

#[test]
fn fifo_scheduling_runs_in_wake_order() {
    let mut sim = Sim::with_config(Config::new(0).scheduling(Scheduling::Fifo));
    let order = sim
        .block_on(async {
            let log = Rc::new(std::cell::RefCell::new(Vec::new()));
            let mut handles = Vec::new();
            for i in 0..5 {
                let log = Rc::clone(&log);
                handles.push(spawn(async move {
                    log.borrow_mut().push(i);
                }));
            }
            for h in handles {
                let _ = h.await;
            }
            let out = log.borrow().clone();
            drop(log);
            out
        })
        .expect("sim finishes");

    assert_eq!(order, vec![0, 1, 2, 3, 4]);
}

#[test]
fn random_scheduling_explores_multiple_interleavings() {
    let mut saw_0_first = false;
    let mut saw_1_first = false;
    for seed in 0..30 {
        let mut sim = Sim::new(seed);
        let first = sim
            .block_on(async {
                let log = Rc::new(std::cell::RefCell::new(Vec::new()));
                let l0 = Rc::clone(&log);
                let l1 = Rc::clone(&log);
                let a = spawn(async move { l0.borrow_mut().push(0) });
                let b = spawn(async move { l1.borrow_mut().push(1) });
                let _ = a.await;
                let _ = b.await;
                log.borrow()[0]
            })
            .expect("sim finishes");
        if first == 0 {
            saw_0_first = true;
        } else {
            saw_1_first = true;
        }
    }
    assert!(saw_0_first && saw_1_first);
}

#[test]
fn deadlock_is_detected() {
    let mut sim = Sim::new(99);
    let err = sim
        .block_on(async {
            let (_tx, rx) = clockwork::sync::oneshot::channel::<u32>();
            // Receiver is dropped? No, _tx stays alive in this future, so nobody wakes rx.
            let _ = rx.await;
            drop(_tx);
        })
        .expect_err("must deadlock");

    assert!(matches!(err, SimError::Deadlock { seed: 99, .. }));
    assert!(err.to_string().contains("CLOCKWORK_SEED=0x63"));
}

#[test]
fn step_limit_is_enforced_and_can_resume() {
    let mut sim = Sim::with_config(Config::new(3).max_steps(Some(5)));
    let err = sim
        .block_on(async {
            loop {
                yield_now().await;
            }
        })
        .expect_err("must hit step limit");

    assert!(matches!(
        err,
        SimError::StepLimit {
            seed: 3,
            steps: 5,
            ..
        }
    ));
    assert_eq!(sim.steps(), 5);

    // Raise step budget and resume cleanly.
    sim.set_max_steps(Some(20));
    let out = sim.block_on(async { 42 }).expect("resumed run completes");
    assert_eq!(out, 42);
}

#[test]
fn time_limit_is_enforced_without_advancing_past_limit() {
    let mut sim = Sim::with_config(Config::new(4).max_time(Some(Duration::from_secs(10))));
    let err = sim
        .block_on(async {
            time::sleep(Duration::from_secs(11)).await;
        })
        .expect_err("must hit time limit");

    assert!(matches!(
        err,
        SimError::TimeLimit {
            seed: 4,
            at,
            ..
        } if at == time::Instant::ZERO
    ));
    assert_eq!(sim.now(), time::Instant::ZERO);
}

#[test]
fn task_panic_poisons_sim_and_unwinds() {
    let mut sim = Sim::new(12);
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
        let _ = sim.block_on(async {
            let h = spawn(async {
                panic!("boom inside task");
            });
            let _ = h.await;
        });
    }));
    assert!(outcome.is_err());
    assert!(sim.is_poisoned());

    let second = panic::catch_unwind(AssertUnwindSafe(|| {
        let _ = sim.block_on(async {});
    }));
    assert!(second.is_err());
}

#[test]
#[should_panic(expected = "nested block_on is not supported")]
fn nested_block_on_panics() {
    let mut outer = Sim::new(1);
    let _ = outer.block_on(async {
        let mut inner = Sim::new(2);
        let _ = inner.block_on(async {});
    });
}

#[test]
fn waking_from_foreign_thread_panics() {
    let mut sim = Sim::new(5);
    let captured_waker: Rc<std::cell::RefCell<Option<Waker>>> =
        Rc::new(std::cell::RefCell::new(None));
    let slot = Rc::clone(&captured_waker);

    let _ = sim.block_on(async move {
        drop(spawn(async move {
            std::future::poll_fn(|cx: &mut Context<'_>| {
                *slot.borrow_mut() = Some(cx.waker().clone());
                Poll::<()>::Pending
            })
            .await;
        }));
        yield_now().await;
    });

    let waker = captured_waker
        .borrow_mut()
        .take()
        .expect("waker captured from task");

    // Deliberately spawn a thread outside simulation to test the foreign-thread guard.
    #[allow(clippy::disallowed_methods)]
    let handle = std::thread::spawn(move || {
        let res = panic::catch_unwind(AssertUnwindSafe(|| waker.wake()));
        assert!(res.is_err(), "foreign-thread wake must panic");
    });
    handle.join().expect("guard thread joined");
}
