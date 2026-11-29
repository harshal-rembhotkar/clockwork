//! Nodes and process lifecycle: crash, restart, task tagging, and per-node
//! clock skew/drift (milestone 4).
//!
//! A [`Cluster`] manages simulated nodes that each own a [`Disk`], a
//! [`ClockSkew`], and an [`Endpoint`] on a shared [`Network`]. Every task
//! spawned inside a node inherits that node's [`NodeId`] so [`Cluster::kill`]
//! aborts all of its tasks, drops in-flight inbound messages, and crashes its
//! disk atomically.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::rc::Rc;

use crate::disk::{Disk, DiskConfig, DiskId};
use crate::net::{Endpoint, NetConfig, NetSender, Network, NodeId};
use crate::task::JoinHandle;
use crate::time::Instant;
use crate::trace::TraceEvent;
use crate::{Handle, context};

/// Per-node clock offset and linear drift relative to the global virtual clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClockSkew {
    /// Initial offset in nanoseconds (may be negative or positive).
    pub offset_nanos: i64,
    /// Drift in parts per million (`+1_000` means +0.1% faster than global time).
    pub drift_ppm: i64,
}

impl ClockSkew {
    /// Zero offset and zero drift (matches the global virtual clock).
    pub const ZERO: Self = Self {
        offset_nanos: 0,
        drift_ppm: 0,
    };

    /// Creates a clock skew with the given offset (nanoseconds) and drift (ppm).
    pub const fn new(offset_nanos: i64, drift_ppm: i64) -> Self {
        Self {
            offset_nanos,
            drift_ppm,
        }
    }

    /// Translates `global_now` into this node's local virtual clock.
    ///
    /// Negative results saturate at [`Instant::ZERO`]; overflows saturate at
    /// [`Instant::MAX`].
    pub fn node_now(self, global_now: Instant) -> Instant {
        let g = i128::from(global_now.as_nanos());
        let drift = (g * i128::from(self.drift_ppm)) / 1_000_000;
        let local = g + i128::from(self.offset_nanos) + drift;
        if local <= 0 {
            Instant::ZERO
        } else if local >= i128::from(u64::MAX) {
            Instant::MAX
        } else {
            Instant::from_nanos(local as u64)
        }
    }
}

/// Configuration for one simulated node inside a [`Cluster`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NodeConfig {
    /// Disk configuration for this node's local storage.
    pub disk: DiskConfig,
    /// Per-node clock offset and drift.
    pub clock_skew: ClockSkew,
}

impl NodeConfig {
    /// Default node configuration (default disk, zero clock skew).
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets [`NodeConfig::disk`].
    pub fn disk(mut self, disk: DiskConfig) -> Self {
        self.disk = disk;
        self
    }

    /// Sets [`NodeConfig::clock_skew`].
    pub fn clock_skew(mut self, skew: ClockSkew) -> Self {
        self.clock_skew = skew;
        self
    }
}

/// Handle passed to a node's boot function on [`Cluster::start`] or
/// [`Cluster::restart`].
pub struct NodeContext<M> {
    id: NodeId,
    handle: Handle,
    endpoint: Endpoint<M>,
    disk: Disk,
    clock_skew: ClockSkew,
}

impl<M: Clone + 'static> NodeContext<M> {
    /// This node's [`NodeId`].
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// Mutable access to this node's network [`Endpoint`].
    pub fn endpoint(&mut self) -> &mut Endpoint<M> {
        &mut self.endpoint
    }

    /// Cloneable [`NetSender`] for this node.
    pub fn sender(&self) -> NetSender<M> {
        self.endpoint.sender()
    }

    /// This node's persistent [`Disk`].
    pub fn disk(&self) -> &Disk {
        &self.disk
    }

    /// This node's local (possibly skewed and drifting) clock.
    pub fn now(&self) -> Instant {
        self.clock_skew.node_now(self.handle.now())
    }

    /// The global simulation clock.
    pub fn global_now(&self) -> Instant {
        self.handle.now()
    }

    /// Spawns a child task tagged with this node's [`NodeId`].
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.handle.spawn_on_node(self.id, future)
    }

    /// Splits out `(endpoint, disk, clock_skew)` when a node needs ownership of
    /// its endpoint across multiple spawned tasks.
    pub fn into_parts(self) -> (Endpoint<M>, Disk, ClockSkew) {
        (self.endpoint, self.disk, self.clock_skew)
    }
}

struct ManagedNode {
    disk: Disk,
    clock_skew: ClockSkew,
    alive: bool,
}

struct ClusterState<M> {
    handle: Handle,
    network: Network<M>,
    nodes: BTreeMap<NodeId, ManagedNode>,
}

/// Coordinates a set of simulated nodes sharing a [`Network`] and individual
/// [`Disk`]s, with crash/restart lifecycle management.
pub struct Cluster<M> {
    state: Rc<RefCell<ClusterState<M>>>,
}

impl<M> Clone for Cluster<M> {
    fn clone(&self) -> Self {
        Self {
            state: Rc::clone(&self.state),
        }
    }
}

impl<M: Clone + 'static> Cluster<M> {
    /// Creates a cluster bound to the currently running simulation.
    ///
    /// # Panics
    ///
    /// Panics if called outside `Sim::block_on`.
    pub fn new(net_config: NetConfig) -> Self {
        Self::with_handle(context::current(), net_config)
    }

    /// Creates a cluster bound to `handle` (can be called before `Sim::block_on`).
    pub fn with_handle(handle: Handle, net_config: NetConfig) -> Self {
        let network = Network::with_handle(handle.clone(), net_config);
        Self {
            state: Rc::new(RefCell::new(ClusterState {
                handle,
                network,
                nodes: BTreeMap::new(),
            })),
        }
    }

    /// The shared simulated [`Network`].
    pub fn network(&self) -> Network<M> {
        self.state.borrow().network.clone()
    }

    /// Registers a node definition (disk + clock skew) without booting it yet.
    ///
    /// # Panics
    ///
    /// Panics if `id` already exists in the cluster.
    pub fn add_node(&self, id: NodeId, config: NodeConfig) -> NodeId {
        let mut state = self.state.borrow_mut();
        assert!(
            !state.nodes.contains_key(&id),
            "clockwork: {id} already exists in Cluster"
        );
        let disk = Disk::with_handle(state.handle.clone(), DiskId::new(id.as_u64()), config.disk);
        state.nodes.insert(
            id,
            ManagedNode {
                disk,
                clock_skew: config.clock_skew,
                alive: false,
            },
        );
        id
    }

    /// Starts a stopped node by registering its network endpoint and spawning
    /// `boot_fn` tagged with `id`.
    ///
    /// # Panics
    ///
    /// Panics if `id` is unknown or already alive.
    pub fn start<F, Fut>(&self, id: NodeId, boot_fn: F) -> JoinHandle<()>
    where
        F: FnOnce(NodeContext<M>) -> Fut,
        Fut: Future<Output = ()> + 'static,
    {
        self.boot_inner(id, boot_fn, false)
    }

    /// Restarts a previously killed node. Its durable [`Disk`] image persists
    /// across the crash while its volatile cache was resolved by [`Self::kill`].
    ///
    /// # Panics
    ///
    /// Panics if `id` is unknown or still alive.
    pub fn restart<F, Fut>(&self, id: NodeId, boot_fn: F) -> JoinHandle<()>
    where
        F: FnOnce(NodeContext<M>) -> Fut,
        Fut: Future<Output = ()> + 'static,
    {
        self.boot_inner(id, boot_fn, true)
    }

    fn boot_inner<F, Fut>(&self, id: NodeId, boot_fn: F, is_restart: bool) -> JoinHandle<()>
    where
        F: FnOnce(NodeContext<M>) -> Fut,
        Fut: Future<Output = ()> + 'static,
    {
        let (handle, endpoint, disk, clock_skew) = {
            let mut state = self.state.borrow_mut();
            let (disk, clock_skew) = {
                let node = state
                    .nodes
                    .get_mut(&id)
                    .unwrap_or_else(|| panic!("clockwork: unknown node {id}"));
                assert!(
                    !node.alive,
                    "clockwork: {id} is already alive; kill it before restarting"
                );
                node.alive = true;
                (node.disk.clone(), node.clock_skew)
            };
            let endpoint = state.network.register(id);
            let handle = state.handle.clone();
            let at = handle.now();
            if is_restart {
                handle.record_event(TraceEvent::NodeRestart { at, node: id });
            } else {
                handle.record_event(TraceEvent::NodeStart { at, node: id });
            }
            (handle, endpoint, disk, clock_skew)
        };

        let ctx = NodeContext {
            id,
            handle: handle.clone(),
            endpoint,
            disk,
            clock_skew,
        };
        handle.spawn_on_node(id, boot_fn(ctx))
    }

    /// Kills `id`: aborts every task tagged with `id`, unregisters it from the
    /// network (dropping in-flight inbound messages), and crashes its disk.
    ///
    /// Returns the number of aborted tasks. Does nothing and returns `0` if
    /// `id` is already stopped.
    ///
    /// # Panics
    ///
    /// Panics if `id` is unknown.
    pub fn kill(&self, id: NodeId) -> usize {
        let (handle, network, disk) = {
            let mut state = self.state.borrow_mut();
            let disk = {
                let node = state
                    .nodes
                    .get_mut(&id)
                    .unwrap_or_else(|| panic!("clockwork: unknown node {id}"));
                if !node.alive {
                    return 0;
                }
                node.alive = false;
                node.disk.clone()
            };
            (state.handle.clone(), state.network.clone(), disk)
        };

        let aborted = handle.abort_node_tasks(id);
        network.unregister(id);
        disk.crash();
        handle.record_event(TraceEvent::NodeKill {
            at: handle.now(),
            node: id,
            aborted_tasks: aborted as u64,
        });
        aborted
    }

    /// Whether `id` is currently running.
    pub fn is_alive(&self, id: NodeId) -> bool {
        self.state.borrow().nodes.get(&id).is_some_and(|n| n.alive)
    }

    /// Returns `id`'s local (possibly skewed) virtual time.
    ///
    /// # Panics
    ///
    /// Panics if `id` is unknown.
    pub fn node_now(&self, id: NodeId) -> Instant {
        let state = self.state.borrow();
        let node = state
            .nodes
            .get(&id)
            .unwrap_or_else(|| panic!("clockwork: unknown node {id}"));
        node.clock_skew.node_now(state.handle.now())
    }

    /// Returns a handle to `id`'s [`Disk`].
    ///
    /// # Panics
    ///
    /// Panics if `id` is unknown.
    pub fn disk(&self, id: NodeId) -> Disk {
        self.state
            .borrow()
            .nodes
            .get(&id)
            .unwrap_or_else(|| panic!("clockwork: unknown node {id}"))
            .disk
            .clone()
    }

    /// All node ids in deterministic ascending order.
    pub fn nodes(&self) -> Vec<NodeId> {
        self.state.borrow().nodes.keys().copied().collect()
    }
}

impl<M> fmt::Debug for Cluster<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.borrow();
        f.debug_struct("Cluster")
            .field("nodes", &state.nodes.len())
            .finish_non_exhaustive()
    }
}
