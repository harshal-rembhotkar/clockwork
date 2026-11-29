//! Single-threaded channels for communication between tasks.
//!
//! These use `Rc`/`RefCell`. They are deterministic and must not cross threads.
//! The simulated network (milestone 2) builds node inboxes on [`mpsc`].

/// A channel that carries a single value.
pub mod oneshot {
    use std::cell::RefCell;
    use std::fmt;
    use std::future::Future;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};

    struct Shared<T> {
        value: Option<T>,
        receiver_waker: Option<Waker>,
        sender_alive: bool,
        receiver_alive: bool,
    }

    /// Creates a oneshot channel.
    pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
        let shared = Rc::new(RefCell::new(Shared {
            value: None,
            receiver_waker: None,
            sender_alive: true,
            receiver_alive: true,
        }));
        (
            Sender {
                shared: Rc::clone(&shared),
            },
            Receiver { shared },
        )
    }

    /// The sending half. Dropping it without sending closes the channel.
    pub struct Sender<T> {
        shared: Rc<RefCell<Shared<T>>>,
    }

    impl<T> Sender<T> {
        /// Sends `value`. Returns it back if the receiver was dropped.
        pub fn send(self, value: T) -> Result<(), T> {
            let waker = {
                let mut shared = self.shared.borrow_mut();
                if !shared.receiver_alive {
                    return Err(value);
                }
                shared.value = Some(value);
                shared.receiver_waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
            Ok(())
        }

        /// Whether the receiver has been dropped.
        pub fn is_closed(&self) -> bool {
            !self.shared.borrow().receiver_alive
        }
    }

    impl<T> Drop for Sender<T> {
        fn drop(&mut self) {
            let waker = {
                let mut shared = self.shared.borrow_mut();
                shared.sender_alive = false;
                shared.receiver_waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    impl<T> fmt::Debug for Sender<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("oneshot::Sender").finish_non_exhaustive()
        }
    }

    /// The receiving half. Await it to get the value.
    pub struct Receiver<T> {
        shared: Rc<RefCell<Shared<T>>>,
    }

    impl<T> Receiver<T> {
        /// Takes the value if it has arrived.
        pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
            let mut shared = self.shared.borrow_mut();
            match shared.value.take() {
                Some(value) => Ok(value),
                None if shared.sender_alive => Err(TryRecvError::Empty),
                None => Err(TryRecvError::Closed),
            }
        }
    }

    impl<T> Future for Receiver<T> {
        type Output = Result<T, RecvError>;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let mut shared = self.shared.borrow_mut();
            if let Some(value) = shared.value.take() {
                return Poll::Ready(Ok(value));
            }
            if !shared.sender_alive {
                return Poll::Ready(Err(RecvError));
            }
            shared.receiver_waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    impl<T> Drop for Receiver<T> {
        fn drop(&mut self) {
            let value = {
                let mut shared = self.shared.borrow_mut();
                shared.receiver_alive = false;
                shared.value.take()
            };
            drop(value);
        }
    }

    impl<T> fmt::Debug for Receiver<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("oneshot::Receiver").finish_non_exhaustive()
        }
    }

    /// The sender was dropped without sending.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct RecvError;

    impl fmt::Display for RecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("oneshot sender dropped without sending")
        }
    }

    impl std::error::Error for RecvError {}

    /// Error from [`Receiver::try_recv`].
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum TryRecvError {
        /// No value yet, and the sender is still alive.
        Empty,
        /// The sender was dropped without sending.
        Closed,
    }

    impl fmt::Display for TryRecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                TryRecvError::Empty => f.write_str("oneshot channel is empty"),
                TryRecvError::Closed => f.write_str("oneshot channel is closed"),
            }
        }
    }

    impl std::error::Error for TryRecvError {}
}

/// An unbounded multi-producer, single-consumer FIFO channel.
pub mod mpsc {
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::fmt;
    use std::future::Future;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};

    struct Shared<T> {
        queue: VecDeque<T>,
        receiver_waker: Option<Waker>,
        senders: usize,
        receiver_alive: bool,
    }

    /// Creates an unbounded channel.
    pub fn unbounded<T>() -> (Sender<T>, Receiver<T>) {
        let shared = Rc::new(RefCell::new(Shared {
            queue: VecDeque::new(),
            receiver_waker: None,
            senders: 1,
            receiver_alive: true,
        }));
        (
            Sender {
                shared: Rc::clone(&shared),
            },
            Receiver { shared },
        )
    }

    /// The sending half. Cloneable. The channel closes when every sender is dropped.
    pub struct Sender<T> {
        shared: Rc<RefCell<Shared<T>>>,
    }

    impl<T> Sender<T> {
        /// Enqueues `value`. Fails, returning it, if the receiver was dropped.
        pub fn send(&self, value: T) -> Result<(), SendError<T>> {
            let waker = {
                let mut shared = self.shared.borrow_mut();
                if !shared.receiver_alive {
                    return Err(SendError(value));
                }
                shared.queue.push_back(value);
                shared.receiver_waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
            Ok(())
        }

        /// Whether the receiver has been dropped.
        pub fn is_closed(&self) -> bool {
            !self.shared.borrow().receiver_alive
        }
    }

    impl<T> Clone for Sender<T> {
        fn clone(&self) -> Self {
            self.shared.borrow_mut().senders += 1;
            Self {
                shared: Rc::clone(&self.shared),
            }
        }
    }

    impl<T> Drop for Sender<T> {
        fn drop(&mut self) {
            let waker = {
                let mut shared = self.shared.borrow_mut();
                shared.senders -= 1;
                if shared.senders == 0 {
                    shared.receiver_waker.take()
                } else {
                    None
                }
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    impl<T> fmt::Debug for Sender<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("mpsc::Sender").finish_non_exhaustive()
        }
    }

    /// The receiving half.
    pub struct Receiver<T> {
        shared: Rc<RefCell<Shared<T>>>,
    }

    impl<T> Receiver<T> {
        /// Receives the next value. Resolves to `None` once every sender is
        /// dropped and the queue is drained.
        pub fn recv(&mut self) -> Recv<'_, T> {
            Recv { receiver: self }
        }

        /// Takes the next value without waiting.
        pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
            let mut shared = self.shared.borrow_mut();
            match shared.queue.pop_front() {
                Some(value) => Ok(value),
                None if shared.senders > 0 => Err(TryRecvError::Empty),
                None => Err(TryRecvError::Disconnected),
            }
        }

        /// Number of queued values.
        pub fn len(&self) -> usize {
            self.shared.borrow().queue.len()
        }

        /// Whether no values are queued.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<T>> {
            let mut shared = self.shared.borrow_mut();
            if let Some(value) = shared.queue.pop_front() {
                return Poll::Ready(Some(value));
            }
            if shared.senders == 0 {
                return Poll::Ready(None);
            }
            shared.receiver_waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    impl<T> Drop for Receiver<T> {
        fn drop(&mut self) {
            let queued = {
                let mut shared = self.shared.borrow_mut();
                shared.receiver_alive = false;
                std::mem::take(&mut shared.queue)
            };
            drop(queued);
        }
    }

    impl<T> fmt::Debug for Receiver<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("mpsc::Receiver")
                .field("len", &self.len())
                .finish_non_exhaustive()
        }
    }

    /// Future returned by [`Receiver::recv`].
    #[must_use = "futures do nothing unless awaited"]
    pub struct Recv<'a, T> {
        receiver: &'a mut Receiver<T>,
    }

    impl<T> Future for Recv<'_, T> {
        type Output = Option<T>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
            self.receiver.poll_recv(cx)
        }
    }

    impl<T> fmt::Debug for Recv<'_, T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("mpsc::Recv").finish_non_exhaustive()
        }
    }

    /// The receiver was dropped. Carries the unsent value.
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub struct SendError<T>(pub T);

    impl<T> fmt::Debug for SendError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("SendError(..)")
        }
    }

    impl<T> fmt::Display for SendError<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("mpsc receiver dropped")
        }
    }

    impl<T> std::error::Error for SendError<T> {}

    /// Error from [`Receiver::try_recv`].
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum TryRecvError {
        /// Nothing queued, and senders remain.
        Empty,
        /// Nothing queued, and every sender was dropped.
        Disconnected,
    }

    impl fmt::Display for TryRecvError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                TryRecvError::Empty => f.write_str("mpsc channel is empty"),
                TryRecvError::Disconnected => f.write_str("mpsc channel is disconnected"),
            }
        }
    }

    impl std::error::Error for TryRecvError {}
}
