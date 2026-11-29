//! Reference replicated key-value store (primary-backup with view fencing and
//! WAL-backed disk persistence) for milestone 6.
//!
//! Includes two planted bugs controllable via [`KvBugConfig`] or Cargo feature
//! flags (`bug-ack-before-fsync` and `bug-stale-read`), designed to be caught
//! automatically by [`crate::linearizability::check_linearizability`] and seed
//! sweeps.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use crate::disk::{Disk, DiskConfig};
use crate::net::{NetConfig, NodeId};
use crate::node::{Cluster, NodeConfig, NodeContext};
use crate::sync::oneshot;
use crate::time;
use crate::trace::fnv1a64;

/// Sector size used by the reference KV's write-ahead log.
pub const KV_SECTOR_SIZE: usize = 64;

/// Toggles for planted bugs in the reference replicated KV.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KvBugConfig {
    /// When `true`, the primary acknowledges `Put` to the client *before*
    /// `disk.fsync()` and backup replication, risking lost acknowledged writes
    /// on crash.
    pub ack_before_fsync: bool,
    /// When `true`, the primary serves `Get` directly from local state without
    /// a quorum read-index round, risking stale reads when partitioned.
    pub stale_read: bool,
}

impl KvBugConfig {
    /// Constructs a [`KvBugConfig`] reflecting the active Cargo feature flags.
    pub const fn from_features() -> Self {
        Self {
            ack_before_fsync: cfg!(feature = "bug-ack-before-fsync"),
            stale_read: cfg!(feature = "bug-stale-read"),
        }
    }
}

/// RPC messages exchanged between KV replicas and clients.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvMsg {
    /// Client write request.
    ClientPut {
        /// Unique request id.
        req_id: u64,
        /// Key to write.
        key: u64,
        /// Value to write.
        value: u64,
    },
    /// Client read request.
    ClientGet {
        /// Unique request id.
        req_id: u64,
        /// Key to read.
        key: u64,
    },
    /// Client response.
    ClientReply {
        /// Matching request id.
        req_id: u64,
        /// `Ok(Some(v))` / `Ok(None)` for reads, `Ok(None)` for writes,
        /// `Err(leader_hint)` if not primary or unable to reach quorum.
        result: Result<Option<u64>, Option<NodeId>>,
    },
    /// Primary-to-backup replication message.
    Replicate {
        /// Current view/term.
        term: u64,
        /// Monotonic log index.
        index: u64,
        /// Key.
        key: u64,
        /// Value.
        value: u64,
    },
    /// Backup acknowledgement of a durable replication entry.
    ReplicateAck {
        /// View/term of the replicated entry.
        term: u64,
        /// Durable log index.
        index: u64,
    },
    /// Quorum lease / read-index check from primary.
    ReadCheck {
        /// Current view/term.
        term: u64,
        /// Unique read check id.
        check_id: u64,
    },
    /// Backup confirmation that `term` is still current.
    ReadCheckAck {
        /// Confirmed term.
        term: u64,
        /// Matching read check id.
        check_id: u64,
    },
    /// View-change directive installing a new term and primary.
    NewView {
        /// New view/term number.
        term: u64,
    },
    /// Backup sends its durable WAL entries to the new primary during view change.
    ViewState {
        /// Term being formed.
        term: u64,
        /// Durable `(index, key, value)` entries recovered from disk.
        entries: Vec<(u64, u64, u64)>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WalEntry {
    term: u64,
    index: u64,
    key: u64,
    value: u64,
}

fn encode_entry(entry: WalEntry) -> [u8; KV_SECTOR_SIZE] {
    let mut buf = [0u8; KV_SECTOR_SIZE];
    buf[0..8].copy_from_slice(&1u64.to_le_bytes()); // magic
    buf[8..16].copy_from_slice(&entry.term.to_le_bytes());
    buf[16..24].copy_from_slice(&entry.index.to_le_bytes());
    buf[24..32].copy_from_slice(&entry.key.to_le_bytes());
    buf[32..40].copy_from_slice(&entry.value.to_le_bytes());
    let csum = fnv1a64(&buf[..KV_SECTOR_SIZE - 8]);
    buf[KV_SECTOR_SIZE - 8..].copy_from_slice(&csum.to_le_bytes());
    buf
}

fn decode_entry(buf: &[u8]) -> Option<WalEntry> {
    if buf.len() != KV_SECTOR_SIZE {
        return None;
    }
    let magic = u64::from_le_bytes(buf[0..8].try_into().ok()?);
    if magic != 1 {
        return None;
    }
    let stored = u64::from_le_bytes(buf[KV_SECTOR_SIZE - 8..].try_into().ok()?);
    if stored != fnv1a64(&buf[..KV_SECTOR_SIZE - 8]) {
        return None;
    }
    Some(WalEntry {
        term: u64::from_le_bytes(buf[8..16].try_into().ok()?),
        index: u64::from_le_bytes(buf[16..24].try_into().ok()?),
        key: u64::from_le_bytes(buf[24..32].try_into().ok()?),
        value: u64::from_le_bytes(buf[32..40].try_into().ok()?),
    })
}

async fn recover_wal(disk: &Disk, max_slots: u64) -> (u64, BTreeMap<u64, (u64, u64)>) {
    let mut max_term = 0u64;
    let mut entries = BTreeMap::new();
    let Ok(bytes) = disk.read(0, max_slots).await else {
        return (0, entries);
    };
    for chunk in bytes.as_chunks::<KV_SECTOR_SIZE>().0 {
        if let Some(e) = decode_entry(chunk) {
            max_term = max_term.max(e.term);
            entries.insert(e.index, (e.key, e.value));
        }
    }
    (max_term, entries)
}

struct PendingPut {
    client: NodeId,
    req_id: u64,
    key: u64,
    value: u64,
    acks: BTreeSet<NodeId>,
    replied: bool,
}

struct PendingRead {
    client: NodeId,
    req_id: u64,
    key: u64,
    acks: BTreeSet<NodeId>,
    replied: bool,
}

type ReplySlot = oneshot::Sender<Result<Option<u64>, Option<NodeId>>>;

/// Manages a 3+ replica [`Cluster`] running the reference replicated KV.
pub struct KvCluster {
    cluster: Cluster<KvMsg>,
    replicas: Vec<NodeId>,
    client_sender: crate::net::NetSender<KvMsg>,
    bugs: KvBugConfig,
    current_term: RefCell<u64>,
    next_req_id: RefCell<u64>,
    client_pending: Rc<RefCell<BTreeMap<u64, ReplySlot>>>,
}

impl KvCluster {
    /// Creates and boots `replica_count` KV replicas plus one client node.
    ///
    /// # Panics
    ///
    /// Panics if `replica_count < 3`.
    pub fn start(
        replica_count: usize,
        net_config: NetConfig,
        disk_config: DiskConfig,
        bugs: KvBugConfig,
    ) -> Self {
        assert!(
            replica_count >= 3,
            "clockwork: KvCluster requires >= 3 replicas"
        );
        let cluster = Cluster::new(net_config);
        let disk_cfg = disk_config.geometry(KV_SECTOR_SIZE, 256);

        let mut replicas = Vec::with_capacity(replica_count);
        for i in 0..replica_count as u64 {
            let id = NodeId::new(i);
            cluster.add_node(id, NodeConfig::new().disk(disk_cfg.clone()));
            replicas.push(id);
        }
        let client_id = NodeId::new(100);
        cluster.add_node(client_id, NodeConfig::new().disk(disk_cfg));

        let client_pending: Rc<RefCell<BTreeMap<u64, ReplySlot>>> =
            Rc::new(RefCell::new(BTreeMap::new()));
        let sender_slot: Rc<RefCell<Option<crate::net::NetSender<KvMsg>>>> =
            Rc::new(RefCell::new(None));

        for &id in &replicas {
            let peers = replicas.clone();
            cluster.start(id, move |ctx| replica_loop(ctx, peers, bugs));
        }

        let pending_clone = Rc::clone(&client_pending);
        let sender_slot_clone = Rc::clone(&sender_slot);
        cluster.start(client_id, move |mut ctx| {
            *sender_slot_clone.borrow_mut() = Some(ctx.sender());
            async move {
                while let Some((_from, msg)) = ctx.endpoint().recv().await {
                    if let KvMsg::ClientReply { req_id, result } = msg
                        && let Some(tx) = pending_clone.borrow_mut().remove(&req_id)
                    {
                        let _ = tx.send(result);
                    }
                }
            }
        });

        let client_sender = sender_slot
            .borrow_mut()
            .take()
            .expect("clockwork: client boot closure runs synchronously");

        Self {
            cluster,
            replicas,
            client_sender,
            bugs,
            current_term: RefCell::new(0),
            next_req_id: RefCell::new(1),
            client_pending,
        }
    }

    /// The underlying [`Cluster`].
    pub fn cluster(&self) -> &Cluster<KvMsg> {
        &self.cluster
    }

    /// Replica [`NodeId`]s.
    pub fn replicas(&self) -> &[NodeId] {
        &self.replicas
    }

    /// Primary [`NodeId`] for `term`.
    pub fn primary_for(&self, term: u64) -> NodeId {
        self.replicas[(term as usize) % self.replicas.len()]
    }

    /// Current view/term number.
    pub fn current_term(&self) -> u64 {
        *self.current_term.borrow()
    }

    /// Kills a replica (aborts its tasks, drops in-flight inbound messages,
    /// crashes its disk).
    pub fn kill_replica(&self, id: NodeId) -> usize {
        self.cluster.kill(id)
    }

    /// Restarts a previously killed replica.
    pub fn restart_replica(&self, id: NodeId) {
        let peers = self.replicas.clone();
        let bugs = self.bugs;
        self.cluster
            .restart(id, move |ctx| replica_loop(ctx, peers, bugs));
    }

    /// Advances the cluster to a new view/term, notifying all live replicas.
    pub fn advance_view(&self) -> u64 {
        let targets: Vec<NodeId> = self
            .replicas
            .iter()
            .copied()
            .filter(|&r| self.cluster.is_alive(r))
            .collect();
        self.advance_view_on(&targets)
    }

    /// Advances the cluster to a new view/term, notifying only `targets`
    /// (models a view change occurring inside a majority partition).
    pub fn advance_view_on(&self, targets: &[NodeId]) -> u64 {
        let new_term = {
            let mut t = self.current_term.borrow_mut();
            *t += 1;
            *t
        };
        for &r in targets {
            if self.cluster.is_alive(r) {
                self.client_sender
                    .send(r, KvMsg::NewView { term: new_term });
            }
        }
        new_term
    }

    /// Sends a `Put` directly to `target` with a timeout.
    pub async fn put_to(
        &self,
        target: NodeId,
        key: u64,
        value: u64,
        timeout: Duration,
    ) -> Result<(), Option<NodeId>> {
        let req_id = {
            let mut id = self.next_req_id.borrow_mut();
            let cur = *id;
            *id += 1;
            cur
        };
        let (tx, rx) = oneshot::channel();
        self.client_pending.borrow_mut().insert(req_id, tx);
        self.client_sender
            .send(target, KvMsg::ClientPut { req_id, key, value });
        match time::timeout(timeout, rx).await {
            Ok(Ok(Ok(_))) => Ok(()),
            Ok(Ok(Err(hint))) => Err(hint),
            _ => {
                self.client_pending.borrow_mut().remove(&req_id);
                Err(None)
            }
        }
    }

    /// Sends a `Get` directly to `target` with a timeout.
    pub async fn get_from(
        &self,
        target: NodeId,
        key: u64,
        timeout: Duration,
    ) -> Result<Option<u64>, Option<NodeId>> {
        let req_id = {
            let mut id = self.next_req_id.borrow_mut();
            let cur = *id;
            *id += 1;
            cur
        };
        let (tx, rx) = oneshot::channel();
        self.client_pending.borrow_mut().insert(req_id, tx);
        self.client_sender
            .send(target, KvMsg::ClientGet { req_id, key });
        match time::timeout(timeout, rx).await {
            Ok(Ok(Ok(val))) => Ok(val),
            Ok(Ok(Err(hint))) => Err(hint),
            _ => {
                self.client_pending.borrow_mut().remove(&req_id);
                Err(None)
            }
        }
    }
}

async fn replica_loop(mut ctx: NodeContext<KvMsg>, peers: Vec<NodeId>, bugs: KvBugConfig) {
    let my_id = ctx.id();
    let quorum = peers.len() / 2 + 1;
    let disk = ctx.disk().clone();
    let (mut term, mut log) = recover_wal(&disk, 256).await;
    let mut kv: BTreeMap<u64, u64> = BTreeMap::new();
    for &(k, v) in log.values() {
        kv.insert(k, v);
    }
    let mut next_index = log.keys().next_back().map_or(0, |&i| i + 1);
    let mut pending_puts: BTreeMap<u64, PendingPut> = BTreeMap::new();
    let mut pending_reads: BTreeMap<u64, PendingRead> = BTreeMap::new();
    let mut next_check_id = 1u64;

    let is_primary = |t: u64| peers[(t as usize) % peers.len()] == my_id;

    while let Some((from, msg)) = ctx.endpoint().recv().await {
        match msg {
            KvMsg::NewView { term: new_term } => {
                if new_term > term {
                    term = new_term;
                    pending_puts.clear();
                    pending_reads.clear();
                    let new_primary = peers[(term as usize) % peers.len()];
                    if new_primary != my_id {
                        let entries: Vec<(u64, u64, u64)> =
                            log.iter().map(|(&i, &(k, v))| (i, k, v)).collect();
                        ctx.sender()
                            .send(new_primary, KvMsg::ViewState { term, entries });
                    }
                }
            }
            KvMsg::ViewState {
                term: msg_term,
                entries,
            } => {
                if msg_term < term || !is_primary(term) {
                    continue;
                }
                let mut changed = false;
                for (idx, k, v) in entries {
                    if let std::collections::btree_map::Entry::Vacant(slot) = log.entry(idx) {
                        let encoded = encode_entry(WalEntry {
                            term,
                            index: idx,
                            key: k,
                            value: v,
                        });
                        if disk.write_sector(idx % 256, &encoded).await.is_ok() {
                            slot.insert((k, v));
                            kv.insert(k, v);
                            next_index = next_index.max(idx + 1);
                            changed = true;
                        }
                    }
                }
                if changed {
                    let _ = disk.fsync().await;
                }
            }
            KvMsg::ClientPut { req_id, key, value } => {
                if !is_primary(term) {
                    let hint = peers[(term as usize) % peers.len()];
                    ctx.sender().send(
                        from,
                        KvMsg::ClientReply {
                            req_id,
                            result: Err(Some(hint)),
                        },
                    );
                    continue;
                }
                let idx = next_index;
                next_index += 1;
                let encoded = encode_entry(WalEntry {
                    term,
                    index: idx,
                    key,
                    value,
                });
                if disk.write_sector(idx % 256, &encoded).await.is_err() {
                    ctx.sender().send(
                        from,
                        KvMsg::ClientReply {
                            req_id,
                            result: Err(None),
                        },
                    );
                    continue;
                }
                if bugs.ack_before_fsync {
                    // PLANTED BUG: acknowledge BEFORE fsync and BEFORE quorum replication!
                    log.insert(idx, (key, value));
                    kv.insert(key, value);
                    ctx.sender().send(
                        from,
                        KvMsg::ClientReply {
                            req_id,
                            result: Ok(None),
                        },
                    );
                    continue;
                }
                if disk.fsync().await.is_err() {
                    ctx.sender().send(
                        from,
                        KvMsg::ClientReply {
                            req_id,
                            result: Err(None),
                        },
                    );
                    continue;
                }
                log.insert(idx, (key, value));
                let mut acks = BTreeSet::new();
                acks.insert(my_id);
                pending_puts.insert(
                    idx,
                    PendingPut {
                        client: from,
                        req_id,
                        key,
                        value,
                        acks,
                        replied: false,
                    },
                );
                for &peer in &peers {
                    if peer != my_id {
                        ctx.sender().send(
                            peer,
                            KvMsg::Replicate {
                                term,
                                index: idx,
                                key,
                                value,
                            },
                        );
                    }
                }
            }
            KvMsg::Replicate {
                term: msg_term,
                index,
                key,
                value,
            } => {
                if msg_term < term {
                    continue;
                }
                if msg_term > term {
                    term = msg_term;
                    pending_puts.clear();
                    pending_reads.clear();
                }
                let encoded = encode_entry(WalEntry {
                    term,
                    index,
                    key,
                    value,
                });
                if disk.write_sector(index % 256, &encoded).await.is_ok()
                    && disk.fsync().await.is_ok()
                {
                    log.insert(index, (key, value));
                    kv.insert(key, value);
                    next_index = next_index.max(index + 1);
                    ctx.sender().send(from, KvMsg::ReplicateAck { term, index });
                }
            }
            KvMsg::ReplicateAck {
                term: msg_term,
                index,
            } => {
                if msg_term != term || !is_primary(term) {
                    continue;
                }
                if let Some(p) = pending_puts.get_mut(&index) {
                    p.acks.insert(from);
                    if !p.replied && p.acks.len() >= quorum {
                        p.replied = true;
                        kv.insert(p.key, p.value);
                        ctx.sender().send(
                            p.client,
                            KvMsg::ClientReply {
                                req_id: p.req_id,
                                result: Ok(None),
                            },
                        );
                    }
                }
            }
            KvMsg::ClientGet { req_id, key } => {
                if !is_primary(term) {
                    let hint = peers[(term as usize) % peers.len()];
                    ctx.sender().send(
                        from,
                        KvMsg::ClientReply {
                            req_id,
                            result: Err(Some(hint)),
                        },
                    );
                    continue;
                }
                if bugs.stale_read {
                    // PLANTED BUG: serve Get directly from local memory without quorum check!
                    let val = kv.get(&key).copied();
                    ctx.sender().send(
                        from,
                        KvMsg::ClientReply {
                            req_id,
                            result: Ok(val),
                        },
                    );
                    continue;
                }
                let check_id = next_check_id;
                next_check_id += 1;
                let mut acks = BTreeSet::new();
                acks.insert(my_id);
                pending_reads.insert(
                    check_id,
                    PendingRead {
                        client: from,
                        req_id,
                        key,
                        acks,
                        replied: false,
                    },
                );
                for &peer in &peers {
                    if peer != my_id {
                        ctx.sender().send(peer, KvMsg::ReadCheck { term, check_id });
                    }
                }
            }
            KvMsg::ReadCheck {
                term: msg_term,
                check_id,
            } => {
                if msg_term < term {
                    continue;
                }
                if msg_term > term {
                    term = msg_term;
                    pending_puts.clear();
                    pending_reads.clear();
                }
                ctx.sender()
                    .send(from, KvMsg::ReadCheckAck { term, check_id });
            }
            KvMsg::ReadCheckAck {
                term: msg_term,
                check_id,
            } => {
                if msg_term != term || !is_primary(term) {
                    continue;
                }
                if let Some(r) = pending_reads.get_mut(&check_id) {
                    r.acks.insert(from);
                    if !r.replied && r.acks.len() >= quorum {
                        r.replied = true;
                        let val = kv.get(&r.key).copied();
                        ctx.sender().send(
                            r.client,
                            KvMsg::ClientReply {
                                req_id: r.req_id,
                                result: Ok(val),
                            },
                        );
                    }
                }
            }
            KvMsg::ClientReply { .. } => {}
        }
    }
}
