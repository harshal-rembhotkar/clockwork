//! Integration tests for single-threaded oneshot and mpsc channels.

use clockwork::sync::{mpsc, oneshot};
use clockwork::{Sim, spawn, time};
use std::time::Duration;

#[test]
fn oneshot_send_receive_and_errors() {
    let mut sim = Sim::new(10);
    sim.block_on(async {
        // Basic send before recv
        let (tx, mut rx) = oneshot::channel();
        assert!(!tx.is_closed());
        tx.send(42).expect("receiver alive");
        assert_eq!(rx.try_recv(), Ok(42));

        // Async recv woken by another task
        let (tx, rx) = oneshot::channel();
        spawn(async move {
            time::sleep(Duration::from_millis(5)).await;
            let _ = tx.send("hello");
        });
        assert_eq!(rx.await, Ok("hello"));

        // Sender dropped -> RecvError
        let (tx, mut rx) = oneshot::channel::<u32>();
        assert_eq!(rx.try_recv(), Err(oneshot::TryRecvError::Empty));
        drop(tx);
        assert_eq!(rx.try_recv(), Err(oneshot::TryRecvError::Closed));
        assert_eq!(rx.await, Err(oneshot::RecvError));

        // Receiver dropped -> send returns value
        let (tx, rx) = oneshot::channel();
        drop(rx);
        assert!(tx.is_closed());
        assert_eq!(tx.send(99), Err(99));
    })
    .expect("sim finishes");
}

#[test]
fn mpsc_unbounded_fifo_and_disconnect() {
    let mut sim = Sim::new(20);
    sim.block_on(async {
        let (tx, mut rx) = mpsc::unbounded();
        assert!(rx.is_empty());

        let tx2 = tx.clone();
        spawn(async move {
            tx.send(1).expect("open");
            time::sleep(Duration::from_millis(1)).await;
            tx.send(2).expect("open");
        });
        spawn(async move {
            time::sleep(Duration::from_millis(2)).await;
            tx2.send(3).expect("open");
        });

        let mut got = Vec::new();
        while let Some(v) = rx.recv().await {
            got.push(v);
        }
        assert_eq!(got, vec![1, 2, 3]);
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));

        // Drop receiver -> send fails
        let (tx, rx) = mpsc::unbounded();
        assert!(!tx.is_closed());
        drop(rx);
        assert!(tx.is_closed());
        assert_eq!(tx.send(7), Err(mpsc::SendError(7)));
    })
    .expect("sim finishes");
}
