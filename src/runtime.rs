//! The simulator: configuration, the runtime handle, and **the run loop**.
//!
//! Read [`Sim::block_on`] top to bottom. It is the whole scheduling policy:
//!
//! 1. If the root task has finished, return its output.
//! 2. Else, if any task is runnable, let the scheduler RNG pick one and poll it.
//! 3. Else, jump the virtual clock to the earliest live timer and wake it.
//! 4. Else, nothing can ever happen again: report a deadlock.

use std::cell::{Cell, RefCell};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread::{self, ThreadId};
use std::time::Duration;

use crate::buggify::{BuggifyReport, BuggifyState, DEFAULT_ENABLE_PROBABILITY};
use crate::context;
use crate::harness::SEED_ENV;
use crate::net::NodeId;
use crate::rng::DetRng;
use crate::task::{Cancel, JoinHandle, JoinState, ReadyQueue, TaskId, TaskWaker};
use crate::time::{Instant, Sleep};
use crate::trace::{Trace, TraceEvent};

/// How the scheduler chooses among runnable tasks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Scheduling {
    /// Pick a uniformly random runnable task, using the `"scheduler"` RNG stream.
    /// Different seeds explore different interleavings.
    #[default]
    Random,
    /// Run tasks in the order they became runnable. Useful for debugging.
    Fifo,
}

/// Simulation configuration. Together with the code, it fully determines a run.
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    /// The seed every RNG stream is derived from.
    pub seed: u64,
    /// The scheduling policy.
    pub scheduling: Scheduling,
    /// Fail with [`SimError::StepLimit`] after this many polls in total.
    pub max_steps: Option<u64>,
    /// Fail with [`SimError::TimeLimit`] instead of advancing the clock past
    /// this point (measured from the start).
    pub max_time: Option<Duration>,
    /// Keep the full event list, not just the hash. Needed for divergence reports.
    pub record_trace: bool,
    /// Probability that each `buggify!()` fault point is enabled for this seed.
    pub buggify_enable_probability: f64,
}

impl Config {
    /// Default for [`Config::max_steps`].
    pub const DEFAULT_MAX_STEPS: u64 = 10_000_000;
    /// Default for [`Config::max_time`]: one virtual day.
    pub const DEFAULT_MAX_TIME: Duration = Duration::from_secs(24 * 60 * 60);

    /// Default configuration for `seed`.
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            scheduling: Scheduling::Random,
            max_steps: Some(Self::DEFAULT_MAX_STEPS),
            max_time: Some(Self::DEFAULT_MAX_TIME),
            record_trace: false,
            buggify_enable_probability: DEFAULT_ENABLE_PROBABILITY,
        }
    }

    /// Sets [`Config::scheduling`].
    pub fn scheduling(mut self, scheduling: Scheduling) -> Self {
        self.scheduling = scheduling;
        self
    }

    /// Sets [`Config::max_steps`].
    pub fn max_steps(mut self, max_steps: Option<u64>) -> Self {
        self.max_steps = max_steps;
        self
    }

    /// Sets [`Config::max_time`].
    pub fn max_time(mut self, max_time: Option<Duration>) -> Self {
        self.max_time = max_time;
        self
    }

    /// Sets [`Config::record_trace`].
    pub fn record_trace(mut self, record_trace: bool) -> Self {
        self.record_trace = record_trace;
        self
    }

    /// Sets [`Config::buggify_enable_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn buggify_enable_probability(mut self, probability: f64) -> Self {
        assert!(
            (0.0..=1.0).contains(&probability),
            "clockwork: buggify_enable_probability must be in 0.0..=1.0, got {probability}"
        );
        self.buggify_enable_probability = probability;
        self
    }
}

/// Why a simulation run stopped without the root task finishing.
///
/// Each variant carries the seed. The `Display` text includes a replay hint.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SimError {
    /// No task is runnable and no timer is pending, but the root task has not finished.
    Deadlock {
        /// The simulation seed.
        seed: u64,
        /// Virtual time when the deadlock was detected.
        at: Instant,
        /// Tasks still alive, including the root task.
        live_tasks: usize,
    },
    /// [`Config::max_steps`] polls were made.
    StepLimit {
        /// The simulation seed.
        seed: u64,
        /// Virtual time when the limit was hit.
        at: Instant,
        /// The limit.
        steps: u64,
    },
    /// The next timer lies beyond [`Config::max_time`].
    TimeLimit {
        /// The simulation seed.
        seed: u64,
        /// Virtual time when the limit was hit (the clock does not advance past it).
        at: Instant,
        /// The limit.
        limit: Duration,
    },
}

impl SimError {
    /// The seed of the failed run.
    pub fn seed(&self) -> u64 {
        match self {
            SimError::Deadlock { seed, .. }
            | SimError::StepLimit { seed, .. }
            | SimError::TimeLimit { seed, .. } => *seed,
        }
    }
}

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SimError::Deadlock { at, live_tasks, .. } => write!(
                f,
                "deadlock at {at}: {live_tasks} live task(s), none runnable, no pending timers"
            )?,
            SimError::StepLimit { at, steps, .. } => {
                write!(f, "step limit of {steps} polls reached at {at}")?;
            }
            SimError::TimeLimit { at, limit, .. } => {
                write!(f, "time limit of {limit:?} reached at {at}")?;
            }
        }
        let seed = self.seed();
        write!(f, " (seed {seed:#x}; replay with {SEED_ENV}={seed:#x})")
    }
}

impl std::error::Error for SimError {}

type LocalFuture = Pin<Box<dyn Future<Output = ()>>>;

struct Task {
    /// `None` while the task is being polled.
    future: Option<LocalFuture>,
    waker: Waker,
    wake_state: Arc<TaskWaker>,
    join: Rc<dyn Cancel>,
    node: Option<NodeId>,
}

/// Identifies a registered timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct TimerId(u64);

struct TimerEntry {
    deadline: Instant,
    waker: Waker,
}

/// Timer heap with lazy deletion. `entries` is the source of truth. A heap
/// item whose id is no longer in `entries` was cancelled and is skipped.
#[derive(Default)]
struct Timers {
    heap: BinaryHeap<Reverse<(Instant, TimerId)>>,
    entries: BTreeMap<TimerId, TimerEntry>,
    next_id: u64,
}

impl Timers {
    fn insert(&mut self, deadline: Instant, waker: Waker) -> TimerId {
        let id = TimerId(self.next_id);
        self.next_id += 1;
        self.heap.push(Reverse((deadline, id)));
        self.entries.insert(id, TimerEntry { deadline, waker });
        id
    }

    fn update_waker(&mut self, id: TimerId, waker: &Waker) {
        if let Some(entry) = self.entries.get_mut(&id)
            && !entry.waker.will_wake(waker)
        {
            entry.waker = waker.clone();
        }
    }

    fn cancel(&mut self, id: TimerId) -> Option<TimerEntry> {
        let removed = self.entries.remove(&id);
        // Compact when cancelled items dominate, so frequent timeouts don't grow the heap.
        if self.heap.len() > 64 && self.heap.len() > 2 * self.entries.len() {
            self.heap = self
                .entries
                .iter()
                .map(|(id, entry)| Reverse((entry.deadline, *id)))
                .collect();
        }
        removed
    }

    /// Earliest deadline among live timers. Discards cancelled heap items.
    fn next_deadline(&mut self) -> Option<Instant> {
        while let Some(&Reverse((deadline, id))) = self.heap.peek() {
            if self.entries.contains_key(&id) {
                return Some(deadline);
            }
            self.heap.pop();
        }
        None
    }

    /// Removes every timer due at or before `now`, returning their wakers in
    /// `(deadline, registration)` order.
    fn take_due(&mut self, now: Instant) -> Vec<Waker> {
        let mut due = Vec::new();
        while let Some(&Reverse((deadline, id))) = self.heap.peek() {
            if deadline > now {
                break;
            }
            self.heap.pop();
            if let Some(entry) = self.entries.remove(&id) {
                due.push(entry.waker);
            }
        }
        due
    }
}

struct Inner {
    config: Config,
    owner: ThreadId,
    clock: Cell<Instant>,
    steps: Cell<u64>,
    next_task_id: Cell<u64>,
    current_task: Cell<Option<TaskId>>,
    current_node: Cell<Option<NodeId>>,
    /// Set while a task is polled. If a poll unwinds, it stays set.
    poisoned: Cell<bool>,
    max_steps: Cell<Option<u64>>,
    max_time: Cell<Option<Duration>>,
    scheduler_rng: RefCell<DetRng>,
    user_rng: RefCell<DetRng>,
    net_rng: RefCell<DetRng>,
    disk_rng: RefCell<DetRng>,
    buggify_rng: RefCell<DetRng>,
    buggify: RefCell<BuggifyState>,
    tasks: RefCell<BTreeMap<TaskId, Task>>,
    ready: ReadyQueue,
    timers: RefCell<Timers>,
    trace: RefCell<Trace>,
}

/// A cheap, cloneable reference to a running simulation.
///
/// Inside `Sim::block_on`, [`Handle::current`] returns it. The free functions
/// ([`crate::spawn`], [`crate::time::sleep`], and others) delegate to it. It is
/// `!Send` by design.
#[derive(Clone)]
pub struct Handle {
    inner: Rc<Inner>,
}

impl Handle {
    /// The handle of the simulation running on this thread.
    ///
    /// # Panics
    ///
    /// Panics outside `Sim::block_on`.
    pub fn current() -> Handle {
        context::current()
    }

    /// The handle of the simulation running on this thread, if any.
    pub fn try_current() -> Option<Handle> {
        context::try_current()
    }

    /// The simulation's seed.
    pub fn seed(&self) -> u64 {
        self.inner.config.seed
    }

    /// The current virtual time.
    pub fn now(&self) -> Instant {
        self.inner.clock.get()
    }

    /// The task currently being polled, if any.
    pub fn current_task(&self) -> Option<TaskId> {
        self.inner.current_task.get()
    }

    /// The [`NodeId`] owning the currently polled task, if any.
    pub fn current_node(&self) -> Option<NodeId> {
        self.inner.current_node.get()
    }

    /// Number of tasks that have neither completed nor been aborted.
    pub fn live_tasks(&self) -> usize {
        self.inner.tasks.borrow().len()
    }

    /// Number of registered, uncancelled timers.
    pub fn pending_timers(&self) -> usize {
        self.inner.timers.borrow().entries.len()
    }

    /// Spawns a task. See [`crate::spawn`]. Inherits the current task's
    /// [`NodeId`] when spawned from inside a node.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.spawn_with_node(self.inner.current_node.get(), future)
    }

    /// Spawns a task explicitly tagged with `node`.
    pub fn spawn_on_node<F>(&self, node: NodeId, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.spawn_with_node(Some(node), future)
    }

    /// Spawns a simulator-internal task (such as packet delivery) that is NOT
    /// owned by the calling node so killing the sender does not abort in-flight
    /// network delivery tasks.
    pub(crate) fn spawn_detached_system<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.spawn_with_node(None, future)
    }

    fn spawn_with_node<F>(&self, node: Option<NodeId>, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        let inner = &self.inner;
        let task = TaskId(inner.next_task_id.get());
        inner.next_task_id.set(task.0 + 1);

        let state = Rc::new(RefCell::new(JoinState::new()));
        let completion = Rc::clone(&state);
        let wrapped = async move {
            let output = future.await;
            JoinState::complete(&completion, output);
        };

        let wake_state = Arc::new(TaskWaker::new(task, Arc::clone(&inner.ready), inner.owner));
        let waker = Waker::from(Arc::clone(&wake_state));
        let join: Rc<dyn Cancel> = state.clone();
        inner.tasks.borrow_mut().insert(
            task,
            Task {
                future: Some(Box::pin(wrapped)),
                waker: waker.clone(),
                wake_state,
                join,
                node,
            },
        );
        inner.trace.borrow_mut().push(TraceEvent::Spawn {
            at: self.now(),
            task,
            parent: inner.current_task.get(),
        });
        waker.wake();
        JoinHandle::new(task, state, self.clone())
    }

    /// Aborts all live tasks tagged with `node` in deterministic [`TaskId`]
    /// order. Returns the number of tasks aborted.
    pub fn abort_node_tasks(&self, node: NodeId) -> usize {
        let task_ids: Vec<TaskId> = self
            .inner
            .tasks
            .borrow()
            .iter()
            .filter_map(|(&id, t)| (t.node == Some(node)).then_some(id))
            .collect();
        let mut count = 0;
        for id in task_ids {
            if self.abort(id) {
                count += 1;
            }
        }
        count
    }

    /// Aborts `task`, dropping its future. Returns `false` if it was not live.
    ///
    /// A task may abort itself. Its current poll then runs to its next
    /// suspension point, and it is never polled again.
    pub fn abort(&self, task: TaskId) -> bool {
        let removed = self.inner.tasks.borrow_mut().remove(&task);
        let Some(mut entry) = removed else {
            return false;
        };
        self.inner.trace.borrow_mut().push(TraceEvent::Abort {
            at: self.now(),
            task,
        });
        entry.join.cancel();
        // Drop the future only after every borrow is released: its destructors
        // may call back into the runtime (for example, `Sleep` cancelling its timer).
        let future = entry.future.take();
        drop(entry);
        drop(future);
        true
    }

    /// Returns a future that completes after `duration` of virtual time.
    pub fn sleep(&self, duration: Duration) -> Sleep {
        Sleep::new(self.clone(), self.now().saturating_add(duration))
    }

    /// Returns a future that completes when the clock reaches `deadline`.
    pub fn sleep_until(&self, deadline: Instant) -> Sleep {
        Sleep::new(self.clone(), deadline)
    }

    /// Runs `f` with the shared `"user"` RNG stream.
    ///
    /// # Panics
    ///
    /// Panics if called re-entrantly from inside `f`.
    pub fn with_rng<R>(&self, f: impl FnOnce(&mut DetRng) -> R) -> R {
        let mut rng = self
            .inner
            .user_rng
            .try_borrow_mut()
            .expect("clockwork: with_rng called re-entrantly");
        f(&mut rng)
    }

    pub(crate) fn with_net_rng<R>(&self, f: impl FnOnce(&mut DetRng) -> R) -> R {
        let mut rng = self
            .inner
            .net_rng
            .try_borrow_mut()
            .expect("clockwork: net RNG borrowed re-entrantly");
        f(&mut rng)
    }

    pub(crate) fn with_disk_rng<R>(&self, f: impl FnOnce(&mut DetRng) -> R) -> R {
        let mut rng = self
            .inner
            .disk_rng
            .try_borrow_mut()
            .expect("clockwork: disk RNG borrowed re-entrantly");
        f(&mut rng)
    }

    pub(crate) fn record_event(&self, event: TraceEvent) {
        self.inner.trace.borrow_mut().push(event);
    }

    pub(crate) fn buggify_check(&self, site: &str, fire_probability: f64) -> bool {
        let fired = {
            let mut rng = self
                .inner
                .buggify_rng
                .try_borrow_mut()
                .expect("clockwork: buggify RNG borrowed re-entrantly");
            self.inner
                .buggify
                .borrow_mut()
                .evaluate(&mut rng, site, fire_probability)
        };
        if fired {
            self.record_event(TraceEvent::Buggify {
                at: self.now(),
                site: site.to_owned(),
            });
        }
        fired
    }

    /// Returns fault-point coverage statistics for this simulation so far.
    pub fn buggify_report(&self) -> BuggifyReport {
        self.inner.buggify.borrow().report()
    }

    /// An independent RNG stream for `label`, derived from the seed. The same
    /// label always gives the same stream, so use distinct labels per
    /// component (for example `"node-3"`).
    pub fn fork_rng(&self, label: &str) -> DetRng {
        DetRng::for_stream(self.seed(), label)
    }

    /// Records a user annotation in the trace. See [`crate::trace::record`].
    pub fn record(&self, message: &str) {
        let at = self.now();
        let task = self.current_task();
        self.inner.trace.borrow_mut().push_user(at, task, message);
    }

    /// The running trace hash.
    pub fn trace_hash(&self) -> u64 {
        self.inner.trace.borrow().hash()
    }

    pub(crate) fn register_timer(&self, deadline: Instant, waker: Waker) -> TimerId {
        self.inner.timers.borrow_mut().insert(deadline, waker)
    }

    pub(crate) fn update_timer_waker(&self, timer: TimerId, waker: &Waker) {
        self.inner.timers.borrow_mut().update_waker(timer, waker);
    }

    pub(crate) fn cancel_timer(&self, timer: TimerId) {
        // Bind the removed entry so its waker is dropped after the borrow ends.
        let removed = self.inner.timers.borrow_mut().cancel(timer);
        drop(removed);
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle")
            .field("seed", &format_args!("{:#x}", self.seed()))
            .field("now", &self.now())
            .finish_non_exhaustive()
    }
}

/// A deterministic simulation: one seed, one virtual clock, one thread.
///
/// ```
/// use clockwork::{Sim, time};
/// use std::time::Duration;
///
/// let mut sim = Sim::new(7);
/// sim.block_on(async { time::sleep(Duration::from_secs(60)).await }).unwrap();
/// assert_eq!(sim.now().since_start(), Duration::from_secs(60));
/// ```
pub struct Sim {
    config: Config,
    handle: Handle,
}

impl Sim {
    /// A simulation with the default [`Config`] for `seed`.
    pub fn new(seed: u64) -> Self {
        Self::with_config(Config::new(seed))
    }

    /// A simulation with an explicit configuration.
    ///
    /// # Panics
    ///
    /// Panics if `config.buggify_enable_probability` is not in `0.0..=1.0`.
    pub fn with_config(config: Config) -> Self {
        assert!(
            (0.0..=1.0).contains(&config.buggify_enable_probability),
            "clockwork: buggify_enable_probability must be in 0.0..=1.0"
        );
        let inner = Inner {
            owner: thread::current().id(),
            clock: Cell::new(Instant::ZERO),
            steps: Cell::new(0),
            next_task_id: Cell::new(0),
            current_task: Cell::new(None),
            current_node: Cell::new(None),
            poisoned: Cell::new(false),
            max_steps: Cell::new(config.max_steps),
            max_time: Cell::new(config.max_time),
            scheduler_rng: RefCell::new(DetRng::for_stream(config.seed, "scheduler")),
            user_rng: RefCell::new(DetRng::for_stream(config.seed, "user")),
            net_rng: RefCell::new(DetRng::for_stream(config.seed, "net")),
            disk_rng: RefCell::new(DetRng::for_stream(config.seed, "disk")),
            buggify_rng: RefCell::new(DetRng::for_stream(config.seed, "buggify")),
            buggify: RefCell::new(BuggifyState::new(config.buggify_enable_probability)),
            tasks: RefCell::new(BTreeMap::new()),
            ready: Arc::new(Mutex::new(VecDeque::new())),
            timers: RefCell::new(Timers::default()),
            trace: RefCell::new(Trace::new(config.record_trace)),
            config: config.clone(),
        };
        Self {
            config,
            handle: Handle {
                inner: Rc::new(inner),
            },
        }
    }

    /// The simulation's handle. Use it to spawn tasks before `block_on`.
    pub fn handle(&self) -> &Handle {
        &self.handle
    }

    /// The configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Updates the step limit, allowing a simulation that hit
    /// [`SimError::StepLimit`] to raise its budget and resume.
    pub fn set_max_steps(&mut self, max_steps: Option<u64>) {
        self.config.max_steps = max_steps;
        self.handle.inner.max_steps.set(max_steps);
    }

    /// Updates the virtual time limit, allowing a simulation that hit
    /// [`SimError::TimeLimit`] to raise its budget and resume.
    pub fn set_max_time(&mut self, max_time: Option<Duration>) {
        self.config.max_time = max_time;
        self.handle.inner.max_time.set(max_time);
    }

    /// The seed.
    pub fn seed(&self) -> u64 {
        self.handle.seed()
    }

    /// The current virtual time.
    pub fn now(&self) -> Instant {
        self.handle.now()
    }

    /// Total polls so far, across all `block_on` calls.
    pub fn steps(&self) -> u64 {
        self.handle.inner.steps.get()
    }

    /// The running trace hash. Equal hashes mean (with overwhelming
    /// probability) identical executions.
    pub fn trace_hash(&self) -> u64 {
        self.handle.trace_hash()
    }

    /// Number of trace events so far.
    pub fn trace_len(&self) -> u64 {
        self.handle.inner.trace.borrow().len()
    }

    /// The recorded events, or `None` unless [`Config::record_trace`] is set.
    pub fn trace_events(&self) -> Option<Vec<crate::trace::TraceEvent>> {
        self.handle.inner.trace.borrow().events().map(<[_]>::to_vec)
    }

    /// Fault-point coverage statistics for this simulation.
    pub fn buggify_report(&self) -> BuggifyReport {
        self.handle.buggify_report()
    }

    /// Whether a task panicked during an earlier run.
    pub fn is_poisoned(&self) -> bool {
        self.handle.inner.poisoned.get()
    }

    /// Runs the simulation until `future` completes, and returns its output.
    ///
    /// `future` runs as a task alongside any others. When it completes, other
    /// tasks stay parked and resume on the next `block_on`.
    ///
    /// # Errors
    ///
    /// [`SimError::Deadlock`], [`SimError::StepLimit`], or
    /// [`SimError::TimeLimit`]. On error the root task is aborted.
    ///
    /// # Panics
    ///
    /// Propagates any panic from any task, after which the `Sim` is
    /// poisoned. Panics if the `Sim` is already poisoned, if called while
    /// another simulation runs on this thread, or if the root task is aborted.
    pub fn block_on<F>(&mut self, future: F) -> Result<F::Output, SimError>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        assert!(
            !self.is_poisoned(),
            "clockwork: this Sim is poisoned by a panic in an earlier run; create a new Sim"
        );
        let _entered = context::enter(self.handle.clone());
        let root = self.handle.spawn(future);
        let result = self.run_until_finished(&root);
        if result.is_err() {
            self.handle.abort(root.id());
        }
        result
    }

    /// The run loop.
    fn run_until_finished<T>(&self, root: &JoinHandle<T>) -> Result<T, SimError> {
        loop {
            if let Some(output) = root.try_take() {
                return Ok(output.unwrap_or_else(|_| {
                    panic!("clockwork: the root task of block_on was aborted")
                }));
            }
            if let Some(task) = self.next_ready() {
                self.poll_task(task)?;
                continue;
            }
            if !self.advance_clock()? {
                return Err(SimError::Deadlock {
                    seed: self.seed(),
                    at: self.now(),
                    live_tasks: self.handle.live_tasks(),
                });
            }
        }
    }

    /// Removes and returns the next runnable task, skipping finished ones.
    fn next_ready(&self) -> Option<TaskId> {
        let inner = &self.handle.inner;
        let mut ready = inner
            .ready
            .lock()
            .expect("clockwork: ready queue mutex poisoned");
        loop {
            let task = match inner.config.scheduling {
                Scheduling::Fifo => ready.pop_front()?,
                Scheduling::Random => {
                    let index = match ready.len() {
                        0 => return None,
                        // Skip the draw when there is no choice to make.
                        1 => 0,
                        len => inner.scheduler_rng.borrow_mut().index(len),
                    };
                    ready
                        .swap_remove_back(index)
                        .expect("clockwork: random index is within the ready queue")
                }
            };
            if inner.tasks.borrow().contains_key(&task) {
                return Some(task);
            }
        }
    }

    /// Polls `task` once.
    fn poll_task(&self, task: TaskId) -> Result<(), SimError> {
        let inner = &self.handle.inner;
        let steps = inner.steps.get() + 1;
        if let Some(max_steps) = inner.max_steps.get()
            && steps > max_steps
        {
            // Put it back (its `queued` flag is still set) so a later run can resume.
            inner
                .ready
                .lock()
                .expect("clockwork: ready queue mutex poisoned")
                .push_front(task);
            return Err(SimError::StepLimit {
                seed: self.seed(),
                at: self.now(),
                steps: max_steps,
            });
        }
        inner.steps.set(steps);

        // Take the future out so the task can spawn/abort/record during its poll.
        let (mut future, waker, node) = {
            let mut tasks = inner.tasks.borrow_mut();
            let entry = tasks
                .get_mut(&task)
                .expect("clockwork: next_ready only returns live tasks");
            entry.wake_state.clear_queued();
            let future = entry
                .future
                .take()
                .expect("clockwork: a task's future is present whenever it is not being polled");
            (future, entry.waker.clone(), entry.node)
        };
        inner.trace.borrow_mut().push(TraceEvent::Poll {
            at: self.now(),
            task,
        });

        inner.current_task.set(Some(task));
        inner.current_node.set(node);
        inner.poisoned.set(true);
        let poll = future.as_mut().poll(&mut Context::from_waker(&waker));
        inner.poisoned.set(false);
        inner.current_node.set(None);
        inner.current_task.set(None);

        match poll {
            Poll::Ready(()) => {
                let entry = inner.tasks.borrow_mut().remove(&task);
                if entry.is_some() {
                    inner.trace.borrow_mut().push(TraceEvent::Complete {
                        at: self.now(),
                        task,
                    });
                }
                drop(entry);
                drop(future);
            }
            Poll::Pending => {
                let aborted_during_poll = {
                    let mut tasks = inner.tasks.borrow_mut();
                    match tasks.get_mut(&task) {
                        Some(entry) => {
                            entry.future = Some(future);
                            None
                        }
                        None => Some(future),
                    }
                };
                drop(aborted_during_poll);
            }
        }
        Ok(())
    }

    /// Jumps the clock to the earliest live timer and wakes every timer due
    /// then. Returns `Ok(false)` if there are no timers.
    fn advance_clock(&self) -> Result<bool, SimError> {
        let inner = &self.handle.inner;
        let from = self.now();
        let (to, due) = {
            let mut timers = inner.timers.borrow_mut();
            let Some(deadline) = timers.next_deadline() else {
                return Ok(false);
            };
            if let Some(limit) = inner.max_time.get()
                && deadline > Instant::ZERO.saturating_add(limit)
            {
                return Err(SimError::TimeLimit {
                    seed: self.seed(),
                    at: from,
                    limit,
                });
            }
            // Timers are only registered for future deadlines, so this never
            // moves backwards. `max` is defence in depth.
            let to = deadline.max(from);
            inner.clock.set(to);
            (to, timers.take_due(to))
        };
        inner
            .trace
            .borrow_mut()
            .push(TraceEvent::Advance { from, to });
        for waker in due {
            waker.wake();
        }
        Ok(true)
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        // Tasks hold `Handle`s (an `Rc` cycle back to `Inner`), so drop them
        // explicitly. Loop in case a destructor spawns.
        loop {
            let tasks = std::mem::take(&mut *self.handle.inner.tasks.borrow_mut());
            if tasks.is_empty() {
                break;
            }
            drop(tasks);
        }
        let timers = std::mem::take(&mut *self.handle.inner.timers.borrow_mut());
        drop(timers);
    }
}

impl fmt::Debug for Sim {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sim")
            .field("config", self.config())
            .field("now", &self.now())
            .field("steps", &self.steps())
            .field("live_tasks", &self.handle.live_tasks())
            .finish()
    }
}
