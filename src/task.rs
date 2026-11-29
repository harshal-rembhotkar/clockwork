//! Tasks: identifiers, join handles, cooperative yielding, and the waker.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, ThreadId};

use crate::context;
use crate::runtime::Handle;

/// Identifies a task within one simulation. Ids are assigned in spawn order,
/// starting at 0, and never reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(pub(crate) u64);

impl TaskId {
    /// The raw id.
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "task-{}", self.0)
    }
}

/// The shared queue of runnable task ids (ADR-012).
pub(crate) type ReadyQueue = Arc<Mutex<VecDeque<TaskId>>>;

/// Waker state for one task (ADR-012).
///
/// `std::task::Waker` must be `Send + Sync`, hence `Arc`/`Mutex`/`AtomicBool`.
/// They are never contended, and a wake from any thread other than the
/// simulation's own panics.
pub(crate) struct TaskWaker {
    task: TaskId,
    queued: AtomicBool,
    ready: ReadyQueue,
    owner: ThreadId,
}

impl TaskWaker {
    pub(crate) fn new(task: TaskId, ready: ReadyQueue, owner: ThreadId) -> Self {
        Self {
            task,
            queued: AtomicBool::new(false),
            ready,
            owner,
        }
    }

    /// Called just before the task is polled, so a wake during the poll re-queues it.
    pub(crate) fn clear_queued(&self) {
        self.queued.store(false, Ordering::Relaxed);
    }
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        assert!(
            thread::current().id() == self.owner,
            "clockwork: {} was woken from a foreign OS thread; real threads are forbidden inside a simulation",
            self.task
        );
        if !self.queued.swap(true, Ordering::Relaxed) {
            self.ready
                .lock()
                .expect("clockwork: ready queue mutex poisoned")
                .push_back(self.task);
        }
    }
}

/// Error returned by awaiting a [`JoinHandle`].
///
/// Task panics are not represented here: they fail the whole simulation (ADR-007).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinError {
    /// The task was aborted before it completed.
    Cancelled,
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinError::Cancelled => f.write_str("task was cancelled"),
        }
    }
}

impl std::error::Error for JoinError {}

/// The completion slot shared by a task and its [`JoinHandle`].
pub(crate) struct JoinState<T> {
    output: Option<Result<T, JoinError>>,
    finished: bool,
    waiter: Option<Waker>,
}

impl<T> JoinState<T> {
    pub(crate) fn new() -> Self {
        Self {
            output: None,
            finished: false,
            waiter: None,
        }
    }

    fn finish(state: &RefCell<Self>, output: Result<T, JoinError>) {
        let waiter = {
            let mut state = state.borrow_mut();
            if state.finished {
                return;
            }
            state.finished = true;
            state.output = Some(output);
            state.waiter.take()
        };
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    /// Stores the task's output, unless it was already cancelled.
    pub(crate) fn complete(state: &RefCell<Self>, value: T) {
        Self::finish(state, Ok(value));
    }
}

/// Type-erased cancellation, so the runtime can abort any task by id.
pub(crate) trait Cancel {
    fn cancel(&self);
}

impl<T> Cancel for RefCell<JoinState<T>> {
    fn cancel(&self) {
        JoinState::finish(self, Err(JoinError::Cancelled));
    }
}

/// An owned permission to await a task's output.
///
/// Dropping a `JoinHandle` *detaches* the task, which keeps running. Use
/// [`JoinHandle::abort`] to cancel it.
pub struct JoinHandle<T> {
    task: TaskId,
    state: Rc<RefCell<JoinState<T>>>,
    handle: Handle,
}

impl<T> JoinHandle<T> {
    pub(crate) fn new(task: TaskId, state: Rc<RefCell<JoinState<T>>>, handle: Handle) -> Self {
        Self {
            task,
            state,
            handle,
        }
    }

    /// The task's id.
    pub fn id(&self) -> TaskId {
        self.task
    }

    /// Whether the task has completed or been aborted.
    pub fn is_finished(&self) -> bool {
        self.state.borrow().finished
    }

    /// Aborts the task. Its future is dropped without being polled again, and
    /// awaiting this handle yields `Err(JoinError::Cancelled)`. Does nothing if
    /// the task has already finished.
    pub fn abort(&self) {
        self.handle.abort(self.task);
    }

    /// Takes the output if the task has finished and it was not taken yet.
    pub(crate) fn try_take(&self) -> Option<Result<T, JoinError>> {
        self.state.borrow_mut().output.take()
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.state.borrow_mut();
        if let Some(output) = state.output.take() {
            return Poll::Ready(output);
        }
        assert!(
            !state.finished,
            "clockwork: JoinHandle polled after it already returned its output"
        );
        match &state.waiter {
            Some(waiter) if waiter.will_wake(cx.waker()) => {}
            _ => state.waiter = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle")
            .field("task", &self.task)
            .field("finished", &self.is_finished())
            .finish()
    }
}

/// Spawns a task onto the current simulation.
///
/// The future need not be `Send`. It first runs when the scheduler picks it,
/// never inline.
///
/// # Panics
///
/// Panics outside a simulation.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    context::current().spawn(future)
}

/// Yields to the scheduler once. The task goes back into the ready queue, so
/// with random scheduling, any other runnable task may run first.
///
/// This is the way to open an interleaving point without passing virtual time.
pub fn yield_now() -> YieldNow {
    YieldNow { yielded: false }
}

/// Future returned by [`yield_now`].
#[derive(Debug)]
#[must_use = "futures do nothing unless awaited"]
pub struct YieldNow {
    yielded: bool,
}

impl Future for YieldNow {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.yielded {
            Poll::Ready(())
        } else {
            self.yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}
