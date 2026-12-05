//! Simulated unreliable packet-switched network.
//!
//! Built on the deterministic core (`spawn`, `time::sleep_until`,
//! `sync::mpsc`, `TraceEvent`, and the `"net"` RNG stream).
//!
//! Messages are typed (`M: Clone + 'static`), with no serialisation overhead.
//! Configured faults cover latency distributions (with optional long tail),
//! packet drops, duplication, reordering (or optional per-link FIFO), and
//! network partitions (explicit or scheduled randomly).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::rc::{Rc, Weak};
use std::time::Duration;

use crate::rng::DetRng;
use crate::sync::mpsc;
use crate::task::JoinHandle;
use crate::time::{self, Instant};
use crate::trace::TraceEvent;
use crate::{Handle, context};

/// Identifies a simulated node on a [`Network`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(u64);

impl NodeId {
    /// Creates a node id from a raw integer.
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// Returns the raw integer id.
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "node-{}", self.0)
    }
}

/// Why a packet was dropped instead of delivered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropReason {
    /// Dropped by [`NetConfig::drop_probability`].
    Fault,
    /// Dropped because sender and receiver are partitioned.
    Partition,
    /// Dropped because the destination [`NodeId`] is not registered.
    NoRoute,
    /// Dropped because the destination endpoint closed its receiver.
    Closed,
}

impl fmt::Display for DropReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DropReason::Fault => f.write_str("fault"),
            DropReason::Partition => f.write_str("partition"),
            DropReason::NoRoute => f.write_str("no-route"),
            DropReason::Closed => f.write_str("closed"),
        }
    }
}

/// Parameters for automatic random partition/heal ticks on a [`Network`].
#[derive(Clone, Debug, PartialEq)]
pub struct PartitionSchedule {
    /// How often the schedule evaluates whether to partition or heal.
    pub interval: Duration,
    /// Probability of installing a random partition when healthy.
    pub partition_probability: f64,
    /// Probability of healing all partitions when partitioned.
    pub heal_probability: f64,
}

impl PartitionSchedule {
    /// Creates a schedule that ticks every `interval`.
    ///
    /// # Panics
    ///
    /// Panics if `interval` is zero.
    pub fn new(interval: Duration) -> Self {
        assert!(
            !interval.is_zero(),
            "clockwork: PartitionSchedule interval must be non-zero"
        );
        Self {
            interval,
            partition_probability: 0.25,
            heal_probability: 0.35,
        }
    }

    /// Sets [`PartitionSchedule::partition_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn partition_probability(mut self, probability: f64) -> Self {
        assert_probability("partition_probability", probability);
        self.partition_probability = probability;
        self
    }

    /// Sets [`PartitionSchedule::heal_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn heal_probability(mut self, probability: f64) -> Self {
        assert_probability("heal_probability", probability);
        self.heal_probability = probability;
        self
    }
}

fn assert_probability(name: &str, probability: f64) {
    assert!(
        (0.0..=1.0).contains(&probability),
        "clockwork: {name} must be in 0.0..=1.0, got {probability}"
    );
}

/// Network latency and fault configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct NetConfig {
    /// Minimum one-way delivery latency.
    pub min_latency: Duration,
    /// Upper bound of the normal one-way delivery latency.
    pub max_latency: Duration,
    /// Probability of sampling from the tail latency range instead of normal.
    pub tail_probability: f64,
    /// Upper bound of the tail latency range (`max_latency..tail_latency`).
    pub tail_latency: Duration,
    /// Probability of dropping an outgoing message.
    pub drop_probability: f64,
    /// Probability of delivering an extra duplicate copy of a message.
    pub duplicate_probability: f64,
    /// When `true`, delivery timestamps along each `(from, to)` link are
    /// monotonic, preserving FIFO order while still adding latency.
    /// When `false` (default), independent latencies naturally reorder messages.
    pub fifo_per_link: bool,
    /// Optional background schedule for random partitions and healing.
    pub random_partitions: Option<PartitionSchedule>,
}

impl Default for NetConfig {
    fn default() -> Self {
        Self {
            min_latency: Duration::from_millis(1),
            max_latency: Duration::from_millis(20),
            tail_probability: 0.0,
            tail_latency: Duration::from_millis(200),
            drop_probability: 0.0,
            duplicate_probability: 0.0,
            fifo_per_link: false,
            random_partitions: None,
        }
    }
}

impl NetConfig {
    /// A configuration with default latencies and zero faults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets [`NetConfig::min_latency`] and [`NetConfig::max_latency`].
    ///
    /// # Panics
    ///
    /// Panics if `max < min`.
    pub fn latency(mut self, min: Duration, max: Duration) -> Self {
        assert!(
            max >= min,
            "clockwork: max_latency ({max:?}) must be >= min_latency ({min:?})"
        );
        self.min_latency = min;
        self.max_latency = max;
        self
    }

    /// Sets [`NetConfig::tail_probability`] and [`NetConfig::tail_latency`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn tail_latency(mut self, probability: f64, max: Duration) -> Self {
        assert_probability("tail_probability", probability);
        self.tail_probability = probability;
        self.tail_latency = max;
        self
    }

    /// Sets [`NetConfig::drop_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn drop_probability(mut self, probability: f64) -> Self {
        assert_probability("drop_probability", probability);
        self.drop_probability = probability;
        self
    }

    /// Sets [`NetConfig::duplicate_probability`].
    ///
    /// # Panics
    ///
    /// Panics if `probability` is not in `0.0..=1.0`.
    pub fn duplicate_probability(mut self, probability: f64) -> Self {
        assert_probability("duplicate_probability", probability);
        self.duplicate_probability = probability;
        self
    }

    /// Sets [`NetConfig::fifo_per_link`].
    pub fn fifo_per_link(mut self, fifo: bool) -> Self {
        self.fifo_per_link = fifo;
        self
    }

    /// Sets [`NetConfig::random_partitions`].
    pub fn random_partitions(mut self, schedule: Option<PartitionSchedule>) -> Self {
        self.random_partitions = schedule;
        self
    }
}

/// Counters of messages and faults observed by a [`Network`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NetStats {
    /// Total `send` calls made across all endpoints.
    pub sent: u64,
    /// Total message deliveries into recipient inboxes (including duplicates).
    pub delivered: u64,
    /// Messages dropped due to [`NetConfig::drop_probability`].
    pub dropped_fault: u64,
    /// Messages dropped due to an active partition.
    pub dropped_partition: u64,
    /// Messages dropped because the destination node was not registered.
    pub dropped_no_route: u64,
    /// Messages dropped because the destination receiver was already dropped.
    pub dropped_closed: u64,
    /// Extra message copies scheduled due to [`NetConfig::duplicate_probability`].
    pub duplicated: u64,
}

type FifoQueue<M> = VecDeque<(Instant, u64, u64, M)>;

struct NetworkState<M> {
    handle: Handle,
    config: NetConfig,
    next_node_id: u64,
    next_seq: u64,
    inboxes: BTreeMap<NodeId, (u64, mpsc::Sender<(NodeId, M)>)>,
    node_generations: BTreeMap<NodeId, u64>,
    isolated: BTreeSet<NodeId>,
    blocked_links: BTreeSet<(NodeId, NodeId)>,
    last_deliver_at: BTreeMap<(NodeId, NodeId), Instant>,
    fifo_queues: BTreeMap<(NodeId, NodeId), FifoQueue<M>>,
    stats: NetStats,
    partition_task: Option<JoinHandle<()>>,
}

impl<M: Clone + 'static> NetworkState<M> {
    fn is_partitioned(&self, from: NodeId, to: NodeId) -> bool {
        if from == to {
            return false;
        }
        self.isolated.contains(&from)
            || self.isolated.contains(&to)
            || self.blocked_links.contains(&(from, to))
    }

    fn partition(&mut self, group_a: &[NodeId], group_b: &[NodeId]) {
        for &a in group_a {
            for &b in group_b {
                if a != b {
                    self.blocked_links.insert((a, b));
                    self.blocked_links.insert((b, a));
                }
            }
        }
        let at = self.handle.now();
        let detail = format!("partition {group_a:?} | {group_b:?}");
        self.handle
            .record_event(TraceEvent::NetPartition { at, detail });
    }

    fn isolate(&mut self, node: NodeId) {
        self.isolated.insert(node);
        let at = self.handle.now();
        self.handle.record_event(TraceEvent::NetPartition {
            at,
            detail: format!("isolate {node}"),
        });
    }

    fn heal(&mut self) {
        self.isolated.clear();
        self.blocked_links.clear();
        let at = self.handle.now();
        self.handle.record_event(TraceEvent::NetHeal { at });
    }

    fn tick_random_partition(&mut self) {
        let Some(schedule) = self.config.random_partitions.clone() else {
            return;
        };
        if self.inboxes.len() < 2 {
            return;
        }
        let currently_partitioned = !self.isolated.is_empty() || !self.blocked_links.is_empty();
        if currently_partitioned {
            let heal = self
                .handle
                .with_net_rng(|rng| rng.chance(schedule.heal_probability));
            if heal {
                self.heal();
            }
            return;
        }
        let trigger = self
            .handle
            .with_net_rng(|rng| rng.chance(schedule.partition_probability));
        if !trigger {
            return;
        }
        let mut nodes: Vec<NodeId> = self.inboxes.keys().copied().collect();
        let split = self.handle.with_net_rng(|rng| {
            rng.shuffle(&mut nodes);
            rng.range(1..nodes.len() as u64) as usize
        });
        let (left, right) = nodes.split_at(split);
        self.partition(left, right);
    }
}

/// A simulated packet-switched network shared by [`Endpoint`]s.
///
/// `!Send` by design. Cheap to clone.
pub struct Network<M> {
    state: Rc<RefCell<NetworkState<M>>>,
}

impl<M> Clone for Network<M> {
    fn clone(&self) -> Self {
        Self {
            state: Rc::clone(&self.state),
        }
    }
}

impl<M: Clone + 'static> Network<M> {
    /// Creates a network bound to the currently running simulation.
    ///
    /// # Panics
    ///
    /// Panics if called outside `Sim::block_on`.
    pub fn new(config: NetConfig) -> Self {
        Self::with_handle(context::current(), config)
    }

    /// Creates a network bound to `handle` (can be called before `Sim::block_on`).
    pub fn with_handle(handle: Handle, config: NetConfig) -> Self {
        let interval = config.random_partitions.as_ref().map(|s| s.interval);
        let state = Rc::new(RefCell::new(NetworkState {
            handle: handle.clone(),
            config,
            next_node_id: 0,
            next_seq: 0,
            inboxes: BTreeMap::new(),
            node_generations: BTreeMap::new(),
            isolated: BTreeSet::new(),
            blocked_links: BTreeSet::new(),
            last_deliver_at: BTreeMap::new(),
            fifo_queues: BTreeMap::new(),
            stats: NetStats::default(),
            partition_task: None,
        }));
        if let Some(interval) = interval {
            let weak: Weak<RefCell<NetworkState<M>>> = Rc::downgrade(&state);
            let task = handle.spawn_detached_system(async move {
                loop {
                    time::sleep(interval).await;
                    let Some(state) = weak.upgrade() else {
                        break;
                    };
                    state.borrow_mut().tick_random_partition();
                }
            });
            state.borrow_mut().partition_task = Some(task);
        }
        Self { state }
    }

    /// Registers `id` and returns its [`Endpoint`].
    ///
    /// # Panics
    ///
    /// Panics if `id` is already registered on this network.
    pub fn register(&self, id: NodeId) -> Endpoint<M> {
        let (tx, rx) = mpsc::unbounded();
        {
            let mut state = self.state.borrow_mut();
            assert!(
                !state.inboxes.contains_key(&id),
                "clockwork: {id} is already registered on this Network"
            );
            let generation = state
                .node_generations
                .entry(id)
                .and_modify(|g| *g += 1)
                .or_insert(1);
            let generation = *generation;
            state.inboxes.insert(id, (generation, tx));
            if id.0 >= state.next_node_id {
                state.next_node_id = id.0 + 1;
            }
        }
        Endpoint {
            id,
            sender: NetSender {
                from: id,
                state: Rc::clone(&self.state),
            },
            rx,
        }
    }

    /// Allocates the next sequential [`NodeId`] and returns its [`Endpoint`].
    pub fn register_next(&self) -> Endpoint<M> {
        let id = {
            let mut state = self.state.borrow_mut();
            let mut candidate = state.next_node_id;
            while state.inboxes.contains_key(&NodeId(candidate)) {
                candidate += 1;
            }
            state.next_node_id = candidate + 1;
            NodeId(candidate)
        };
        self.register(id)
    }

    /// Removes `id` from the routing table. In-flight deliveries to `id` will
    /// be dropped as [`DropReason::NoRoute`]. Returns `true` if `id` was
    /// registered.
    pub fn unregister(&self, id: NodeId) -> bool {
        let removed = {
            let mut state = self.state.borrow_mut();
            let removed = state.inboxes.remove(&id);
            state.fifo_queues.retain(|&(_, to), _| to != id);
            state.last_deliver_at.retain(|&(_, to), _| to != id);
            removed
        };
        let existed = removed.is_some();
        drop(removed);
        existed
    }

    /// All registered node ids in deterministic ascending order.
    pub fn nodes(&self) -> Vec<NodeId> {
        self.state.borrow().inboxes.keys().copied().collect()
    }

    /// Blocks bidirectional communication between `group_a` and `group_b`.
    pub fn partition(&self, group_a: &[NodeId], group_b: &[NodeId]) {
        self.state.borrow_mut().partition(group_a, group_b);
    }

    /// Blocks all traffic between `node` and every other node until [`Self::heal`].
    pub fn isolate(&self, node: NodeId) {
        self.state.borrow_mut().isolate(node);
    }

    /// Removes all active partitions and isolations.
    pub fn heal(&self) {
        self.state.borrow_mut().heal();
    }

    /// Whether traffic from `from` to `to` is currently blocked by a partition.
    pub fn is_partitioned(&self, from: NodeId, to: NodeId) -> bool {
        self.state.borrow().is_partitioned(from, to)
    }

    /// Runs one step of the configured random partition schedule immediately.
    pub fn tick_random_partition(&self) {
        self.state.borrow_mut().tick_random_partition();
    }

    /// Stops the automatic random partition background task, if running.
    pub fn stop_partition_schedule(&self) {
        let task = self.state.borrow_mut().partition_task.take();
        if let Some(task) = task {
            task.abort();
        }
    }

    /// Current network configuration.
    pub fn config(&self) -> NetConfig {
        self.state.borrow().config.clone()
    }

    /// Replaces the network configuration at runtime (e.g. to disable faults
    /// during a liveness phase). Updates the background partition schedule task
    /// if [`NetConfig::random_partitions`] changed.
    pub fn set_config(&self, config: NetConfig) {
        let (old_task, new_interval, handle) = {
            let mut state = self.state.borrow_mut();
            let old_interval = state.config.random_partitions.as_ref().map(|s| s.interval);
            let new_interval = config.random_partitions.as_ref().map(|s| s.interval);
            state.config = config;
            if old_interval == new_interval {
                return;
            }
            (
                state.partition_task.take(),
                new_interval,
                state.handle.clone(),
            )
        };
        if let Some(task) = old_task {
            task.abort();
        }
        if let Some(interval) = new_interval {
            let weak: Weak<RefCell<NetworkState<M>>> = Rc::downgrade(&self.state);
            let task = handle.spawn_detached_system(async move {
                loop {
                    time::sleep(interval).await;
                    let Some(state) = weak.upgrade() else {
                        break;
                    };
                    state.borrow_mut().tick_random_partition();
                }
            });
            self.state.borrow_mut().partition_task = Some(task);
        }
    }

    /// Counters of sent, delivered, duplicated, and dropped messages.
    pub fn stats(&self) -> NetStats {
        self.state.borrow().stats
    }
}

impl<M> fmt::Debug for Network<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.borrow();
        f.debug_struct("Network")
            .field("nodes", &state.inboxes.len())
            .field("stats", &state.stats)
            .finish_non_exhaustive()
    }
}

/// Cloneable sending half for a node on a [`Network`].
pub struct NetSender<M> {
    from: NodeId,
    state: Rc<RefCell<NetworkState<M>>>,
}

impl<M> Clone for NetSender<M> {
    fn clone(&self) -> Self {
        Self {
            from: self.from,
            state: Rc::clone(&self.state),
        }
    }
}

impl<M: Clone + 'static> NetSender<M> {
    /// The node id this sender transmits from.
    pub fn id(&self) -> NodeId {
        self.from
    }

    /// Sends `message` to `to` through the simulated fault and latency model.
    pub fn send(&self, to: NodeId, message: M) {
        let from = self.from;
        let (fifo, target_gen, deliveries): (bool, u64, Vec<(Instant, u64)>) = {
            let mut state = self.state.borrow_mut();
            let now = state.handle.now();
            let seq = state.next_seq;
            state.next_seq += 1;
            state.stats.sent += 1;
            state.handle.record_event(TraceEvent::NetSend {
                at: now,
                from,
                to,
                seq,
            });

            let Some(&(target_gen, _)) = state.inboxes.get(&to) else {
                state.stats.dropped_no_route += 1;
                state.handle.record_event(TraceEvent::NetDrop {
                    at: now,
                    from,
                    to,
                    seq,
                    reason: DropReason::NoRoute,
                });
                return;
            };
            if state.is_partitioned(from, to) {
                state.stats.dropped_partition += 1;
                state.handle.record_event(TraceEvent::NetDrop {
                    at: now,
                    from,
                    to,
                    seq,
                    reason: DropReason::Partition,
                });
                return;
            }

            let cfg = &state.config;
            let (dropped, duplicated) = state.handle.with_net_rng(|rng| {
                let dropped = rng.chance(cfg.drop_probability);
                let duplicated = rng.chance(cfg.duplicate_probability);
                (dropped, duplicated)
            });

            if dropped {
                state.stats.dropped_fault += 1;
                state.handle.record_event(TraceEvent::NetDrop {
                    at: now,
                    from,
                    to,
                    seq,
                    reason: DropReason::Fault,
                });
                return;
            }

            let copies = if duplicated {
                state.stats.duplicated += 1;
                2
            } else {
                1
            };

            let fifo = state.config.fifo_per_link;
            let mut out = Vec::with_capacity(copies);
            for _ in 0..copies {
                let latency = state
                    .handle
                    .with_net_rng(|rng| sample_latency(rng, &state.config));
                let mut deliver_at = now.saturating_add(latency);
                if fifo && let Some(&prev) = state.last_deliver_at.get(&(from, to)) {
                    deliver_at = deliver_at.max(prev);
                }
                state.last_deliver_at.insert((from, to), deliver_at);
                if fifo {
                    state.fifo_queues.entry((from, to)).or_default().push_back((
                        deliver_at,
                        seq,
                        target_gen,
                        message.clone(),
                    ));
                }
                out.push((deliver_at, seq));
            }
            (fifo, target_gen, out)
        };

        let handle = self.state.borrow().handle.clone();
        for (deliver_at, seq) in deliveries {
            let state_rc = Rc::clone(&self.state);
            if fifo {
                handle.spawn_detached_system(async move {
                    time::sleep_until(deliver_at).await;
                    deliver_fifo_due(state_rc, from, to);
                });
            } else {
                let payload = message.clone();
                handle.spawn_detached_system(async move {
                    time::sleep_until(deliver_at).await;
                    deliver_packet(state_rc, from, to, seq, target_gen, payload);
                });
            }
        }
    }
}

fn deliver_fifo_due<M: Clone + 'static>(
    state_rc: Rc<RefCell<NetworkState<M>>>,
    from: NodeId,
    to: NodeId,
) {
    let due = {
        let mut state = state_rc.borrow_mut();
        let now = state.handle.now();
        let Some(queue) = state.fifo_queues.get_mut(&(from, to)) else {
            return;
        };
        let mut drained = Vec::new();
        while let Some((due_at, _, _, _)) = queue.front() {
            if *due_at > now {
                break;
            }
            let (_, seq, target_gen, payload) = queue
                .pop_front()
                .expect("clockwork: fifo queue non-empty after front()");
            drained.push((seq, target_gen, payload));
        }
        if queue.is_empty() {
            state.fifo_queues.remove(&(from, to));
        }
        drained
    };
    for (seq, target_gen, payload) in due {
        deliver_packet(Rc::clone(&state_rc), from, to, seq, target_gen, payload);
    }
}

fn deliver_packet<M: Clone + 'static>(
    state_rc: Rc<RefCell<NetworkState<M>>>,
    from: NodeId,
    to: NodeId,
    seq: u64,
    target_gen: u64,
    payload: M,
) {
    let inbox = {
        let mut state = state_rc.borrow_mut();
        let now = state.handle.now();
        if state.is_partitioned(from, to) {
            state.stats.dropped_partition += 1;
            state.handle.record_event(TraceEvent::NetDrop {
                at: now,
                from,
                to,
                seq,
                reason: DropReason::Partition,
            });
            return;
        }
        let Some((current_gen, inbox)) = state.inboxes.get(&to) else {
            state.stats.dropped_no_route += 1;
            state.handle.record_event(TraceEvent::NetDrop {
                at: now,
                from,
                to,
                seq,
                reason: DropReason::NoRoute,
            });
            return;
        };
        if *current_gen != target_gen {
            state.stats.dropped_no_route += 1;
            state.handle.record_event(TraceEvent::NetDrop {
                at: now,
                from,
                to,
                seq,
                reason: DropReason::NoRoute,
            });
            return;
        }
        inbox.clone()
    };

    let sent_ok = inbox.send((from, payload)).is_ok();
    let mut state = state_rc.borrow_mut();
    let now = state.handle.now();
    if !sent_ok {
        state.stats.dropped_closed += 1;
        state.handle.record_event(TraceEvent::NetDrop {
            at: now,
            from,
            to,
            seq,
            reason: DropReason::Closed,
        });
        return;
    }
    state.stats.delivered += 1;
    state.handle.record_event(TraceEvent::NetDeliver {
        at: now,
        from,
        to,
        seq,
    });
}

fn sample_latency(rng: &mut DetRng, cfg: &NetConfig) -> Duration {
    let is_tail = rng.chance(cfg.tail_probability);
    let lo = cfg.min_latency;
    let hi = cfg.max_latency.max(lo);
    if is_tail {
        let tail_hi = cfg.tail_latency.max(hi);
        if hi < tail_hi {
            rng.duration(hi..tail_hi)
        } else {
            hi
        }
    } else if lo < hi {
        rng.duration(lo..hi)
    } else {
        lo
    }
}

impl<M> fmt::Debug for NetSender<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NetSender")
            .field("from", &self.from)
            .finish_non_exhaustive()
    }
}

/// A node's network endpoint: send messages and receive inbound `(from, msg)` pairs.
pub struct Endpoint<M> {
    id: NodeId,
    sender: NetSender<M>,
    rx: mpsc::Receiver<(NodeId, M)>,
}

impl<M: Clone + 'static> Endpoint<M> {
    /// This endpoint's [`NodeId`].
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Returns a cloneable sending half for tasks on the same node.
    pub fn sender(&self) -> NetSender<M> {
        self.sender.clone()
    }

    /// Sends `message` to `to`.
    pub fn send(&self, to: NodeId, message: M) {
        self.sender.send(to, message);
    }

    /// Awaits the next inbound `(from, message)`.
    pub async fn recv(&mut self) -> Option<(NodeId, M)> {
        self.rx.recv().await
    }

    /// Takes the next inbound message without waiting, if any.
    pub fn try_recv(&mut self) -> Result<(NodeId, M), mpsc::TryRecvError> {
        self.rx.try_recv()
    }

    /// Splits into a cloneable [`NetSender`] and the underlying [`mpsc::Receiver`].
    pub fn split(self) -> (NetSender<M>, mpsc::Receiver<(NodeId, M)>) {
        (self.sender, self.rx)
    }
}

impl<M> fmt::Debug for Endpoint<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
