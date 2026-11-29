//! The execution trace: a running fingerprint of everything the scheduler did
//! (ADR-009).
//!
//! Every spawn, poll, completion, abort, clock advance, and user [`record`]
//! updates a 64-bit FNV-1a hash. With `Config::record_trace` the full event
//! list is kept as well, so [`first_divergence`] can point at the exact step
//! where two runs of the same seed stopped agreeing.

use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::path::Path;

use crate::context;
use crate::disk::DiskId;
use crate::net::{DropReason, NodeId};
use crate::task::TaskId;
use crate::time::Instant;

/// One scheduling-relevant event.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TraceEvent {
    /// A task was spawned.
    Spawn {
        /// Virtual time of the event.
        at: Instant,
        /// The new task.
        task: TaskId,
        /// The task that spawned it, or `None` if spawned from outside any task.
        parent: Option<TaskId>,
    },
    /// A task was polled.
    Poll {
        /// Virtual time of the event.
        at: Instant,
        /// The polled task.
        task: TaskId,
    },
    /// A task's future returned `Ready`.
    Complete {
        /// Virtual time of the event.
        at: Instant,
        /// The finished task.
        task: TaskId,
    },
    /// A task was aborted before completing.
    Abort {
        /// Virtual time of the event.
        at: Instant,
        /// The aborted task.
        task: TaskId,
    },
    /// The virtual clock jumped forward.
    Advance {
        /// Time before the jump.
        from: Instant,
        /// Time after the jump.
        to: Instant,
    },
    /// A user annotation from [`record`].
    User {
        /// Virtual time of the event.
        at: Instant,
        /// The task that recorded it, if any.
        task: Option<TaskId>,
        /// The annotation.
        message: String,
    },
    /// A network packet was submitted for delivery.
    NetSend {
        /// Virtual time of the send.
        at: Instant,
        /// Sending node.
        from: NodeId,
        /// Destination node.
        to: NodeId,
        /// Per-network sequence number.
        seq: u64,
    },
    /// A network packet was delivered into the recipient inbox.
    NetDeliver {
        /// Virtual time of delivery.
        at: Instant,
        /// Sending node.
        from: NodeId,
        /// Destination node.
        to: NodeId,
        /// Per-network sequence number.
        seq: u64,
    },
    /// A network packet was dropped.
    NetDrop {
        /// Virtual time of the drop.
        at: Instant,
        /// Sending node.
        from: NodeId,
        /// Destination node.
        to: NodeId,
        /// Per-network sequence number.
        seq: u64,
        /// Why it was dropped.
        reason: DropReason,
    },
    /// Network links were partitioned or a node was isolated.
    NetPartition {
        /// Virtual time of the partition.
        at: Instant,
        /// Human-readable partition description.
        detail: String,
    },
    /// All network partitions were healed.
    NetHeal {
        /// Virtual time of healing.
        at: Instant,
    },
    /// A disk read completed.
    DiskRead {
        /// Virtual time of completion.
        at: Instant,
        /// Target disk.
        disk: DiskId,
        /// First sector read.
        start_sector: u64,
        /// Number of sectors read.
        sectors: u64,
    },
    /// A disk write landed in the volatile write cache.
    DiskWrite {
        /// Virtual time of completion.
        at: Instant,
        /// Target disk.
        disk: DiskId,
        /// First sector written.
        start_sector: u64,
        /// Number of sectors written.
        sectors: u64,
    },
    /// A disk fsync completed or failed.
    DiskFsync {
        /// Virtual time of completion.
        at: Instant,
        /// Target disk.
        disk: DiskId,
        /// Whether the fsync succeeded.
        ok: bool,
    },
    /// A disk experienced power loss and resolved its volatile cache.
    DiskCrash {
        /// Virtual time of the crash.
        at: Instant,
        /// Target disk.
        disk: DiskId,
        /// Dirty sectors persisted to durable storage.
        persisted_sectors: u64,
        /// Dirty sectors discarded.
        lost_sectors: u64,
        /// Byte split offset if a sector was partially torn.
        torn_byte: Option<usize>,
    },
    /// A disk read failed with an injected I/O error.
    DiskError {
        /// Virtual time of the error.
        at: Instant,
        /// Target disk.
        disk: DiskId,
        /// Sector that errored.
        sector: u64,
    },
    /// A latent single-bit flip occurred on a durable sector.
    DiskCorrupt {
        /// Virtual time of corruption.
        at: Instant,
        /// Target disk.
        disk: DiskId,
        /// Corrupted sector.
        sector: u64,
        /// Byte offset inside the sector.
        byte_offset: usize,
        /// Bit index (`0..8`) flipped.
        bit: u8,
    },
    /// A node started for the first time.
    NodeStart {
        /// Virtual time of start.
        at: Instant,
        /// Started node.
        node: NodeId,
    },
    /// A node was killed (tasks aborted, network unregistered, disk crashed).
    NodeKill {
        /// Virtual time of kill.
        at: Instant,
        /// Killed node.
        node: NodeId,
        /// Number of tasks aborted.
        aborted_tasks: u64,
    },
    /// A previously killed node restarted.
    NodeRestart {
        /// Virtual time of restart.
        at: Instant,
        /// Restarted node.
        node: NodeId,
    },
    /// A `buggify!()` fault point fired.
    Buggify {
        /// Virtual time when it fired.
        at: Instant,
        /// Fault-point site identifier.
        site: String,
    },
}

const TAG_SPAWN: u8 = 1;
const TAG_POLL: u8 = 2;
const TAG_COMPLETE: u8 = 3;
const TAG_ABORT: u8 = 4;
const TAG_ADVANCE: u8 = 5;
const TAG_USER: u8 = 6;
const TAG_NET_SEND: u8 = 7;
const TAG_NET_DELIVER: u8 = 8;
const TAG_NET_DROP: u8 = 9;
const TAG_NET_PARTITION: u8 = 10;
const TAG_NET_HEAL: u8 = 11;
const TAG_DISK_READ: u8 = 12;
const TAG_DISK_WRITE: u8 = 13;
const TAG_DISK_FSYNC: u8 = 14;
const TAG_DISK_CRASH: u8 = 15;
const TAG_DISK_ERROR: u8 = 16;
const TAG_DISK_CORRUPT: u8 = 17;
const TAG_NODE_START: u8 = 18;
const TAG_NODE_KILL: u8 = 19;
const TAG_NODE_RESTART: u8 = 20;
const TAG_BUGGIFY: u8 = 21;

impl TraceEvent {
    fn hash_into(&self, hasher: &mut Fnv64) {
        match self {
            TraceEvent::Spawn { at, task, parent } => {
                hasher.write(&[TAG_SPAWN]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(task.as_u64());
                hash_optional_task(hasher, *parent);
            }
            TraceEvent::Poll { at, task } => hash_task_event(hasher, TAG_POLL, *at, *task),
            TraceEvent::Complete { at, task } => hash_task_event(hasher, TAG_COMPLETE, *at, *task),
            TraceEvent::Abort { at, task } => hash_task_event(hasher, TAG_ABORT, *at, *task),
            TraceEvent::Advance { from, to } => {
                hasher.write(&[TAG_ADVANCE]);
                hasher.write_u64(from.as_nanos());
                hasher.write_u64(to.as_nanos());
            }
            TraceEvent::User { at, task, message } => hash_user(hasher, *at, *task, message),
            TraceEvent::NetSend { at, from, to, seq } => {
                hash_net_packet(hasher, TAG_NET_SEND, *at, *from, *to, *seq);
            }
            TraceEvent::NetDeliver { at, from, to, seq } => {
                hash_net_packet(hasher, TAG_NET_DELIVER, *at, *from, *to, *seq);
            }
            TraceEvent::NetDrop {
                at,
                from,
                to,
                seq,
                reason,
            } => {
                hash_net_packet(hasher, TAG_NET_DROP, *at, *from, *to, *seq);
                let code = match reason {
                    DropReason::Fault => 1,
                    DropReason::Partition => 2,
                    DropReason::NoRoute => 3,
                    DropReason::Closed => 4,
                };
                hasher.write(&[code]);
            }
            TraceEvent::NetPartition { at, detail } => {
                hasher.write(&[TAG_NET_PARTITION]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(detail.len() as u64);
                hasher.write(detail.as_bytes());
            }
            TraceEvent::NetHeal { at } => {
                hasher.write(&[TAG_NET_HEAL]);
                hasher.write_u64(at.as_nanos());
            }
            TraceEvent::DiskRead {
                at,
                disk,
                start_sector,
                sectors,
            } => hash_disk_io(hasher, TAG_DISK_READ, *at, *disk, *start_sector, *sectors),
            TraceEvent::DiskWrite {
                at,
                disk,
                start_sector,
                sectors,
            } => hash_disk_io(hasher, TAG_DISK_WRITE, *at, *disk, *start_sector, *sectors),
            TraceEvent::DiskFsync { at, disk, ok } => {
                hasher.write(&[TAG_DISK_FSYNC]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(disk.as_u64());
                hasher.write(&[u8::from(*ok)]);
            }
            TraceEvent::DiskCrash {
                at,
                disk,
                persisted_sectors,
                lost_sectors,
                torn_byte,
            } => {
                hasher.write(&[TAG_DISK_CRASH]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(disk.as_u64());
                hasher.write_u64(*persisted_sectors);
                hasher.write_u64(*lost_sectors);
                match torn_byte {
                    None => hasher.write(&[0]),
                    Some(offset) => {
                        hasher.write(&[1]);
                        hasher.write_u64(*offset as u64);
                    }
                }
            }
            TraceEvent::DiskError { at, disk, sector } => {
                hasher.write(&[TAG_DISK_ERROR]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(disk.as_u64());
                hasher.write_u64(*sector);
            }
            TraceEvent::DiskCorrupt {
                at,
                disk,
                sector,
                byte_offset,
                bit,
            } => {
                hasher.write(&[TAG_DISK_CORRUPT]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(disk.as_u64());
                hasher.write_u64(*sector);
                hasher.write_u64(*byte_offset as u64);
                hasher.write(&[*bit]);
            }
            TraceEvent::NodeStart { at, node } => {
                hasher.write(&[TAG_NODE_START]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(node.as_u64());
            }
            TraceEvent::NodeKill {
                at,
                node,
                aborted_tasks,
            } => {
                hasher.write(&[TAG_NODE_KILL]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(node.as_u64());
                hasher.write_u64(*aborted_tasks);
            }
            TraceEvent::NodeRestart { at, node } => {
                hasher.write(&[TAG_NODE_RESTART]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(node.as_u64());
            }
            TraceEvent::Buggify { at, site } => {
                hasher.write(&[TAG_BUGGIFY]);
                hasher.write_u64(at.as_nanos());
                hasher.write_u64(site.len() as u64);
                hasher.write(site.as_bytes());
            }
        }
    }
}

fn hash_net_packet(hasher: &mut Fnv64, tag: u8, at: Instant, from: NodeId, to: NodeId, seq: u64) {
    hasher.write(&[tag]);
    hasher.write_u64(at.as_nanos());
    hasher.write_u64(from.as_u64());
    hasher.write_u64(to.as_u64());
    hasher.write_u64(seq);
}

fn hash_disk_io(
    hasher: &mut Fnv64,
    tag: u8,
    at: Instant,
    disk: DiskId,
    start_sector: u64,
    sectors: u64,
) {
    hasher.write(&[tag]);
    hasher.write_u64(at.as_nanos());
    hasher.write_u64(disk.as_u64());
    hasher.write_u64(start_sector);
    hasher.write_u64(sectors);
}

fn hash_task_event(hasher: &mut Fnv64, tag: u8, at: Instant, task: TaskId) {
    hasher.write(&[tag]);
    hasher.write_u64(at.as_nanos());
    hasher.write_u64(task.as_u64());
}

fn hash_optional_task(hasher: &mut Fnv64, task: Option<TaskId>) {
    match task {
        None => hasher.write(&[0]),
        Some(task) => {
            hasher.write(&[1]);
            hasher.write_u64(task.as_u64());
        }
    }
}

fn hash_user(hasher: &mut Fnv64, at: Instant, task: Option<TaskId>, message: &str) {
    hasher.write(&[TAG_USER]);
    hasher.write_u64(at.as_nanos());
    hash_optional_task(hasher, task);
    hasher.write_u64(message.len() as u64);
    hasher.write(message.as_bytes());
}

impl fmt::Display for TraceEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TraceEvent::Spawn { at, task, parent } => match parent {
                Some(parent) => write!(f, "[{at}] spawn {task} (by {parent})"),
                None => write!(f, "[{at}] spawn {task}"),
            },
            TraceEvent::Poll { at, task } => write!(f, "[{at}] poll {task}"),
            TraceEvent::Complete { at, task } => write!(f, "[{at}] complete {task}"),
            TraceEvent::Abort { at, task } => write!(f, "[{at}] abort {task}"),
            TraceEvent::Advance { from, to } => write!(f, "[{to}] advance from {from}"),
            TraceEvent::User { at, task, message } => match task {
                Some(task) => write!(f, "[{at}] {task}: {message}"),
                None => write!(f, "[{at}] {message}"),
            },
            TraceEvent::NetSend { at, from, to, seq } => {
                write!(f, "[{at}] net send #{seq} {from} -> {to}")
            }
            TraceEvent::NetDeliver { at, from, to, seq } => {
                write!(f, "[{at}] net deliver #{seq} {from} -> {to}")
            }
            TraceEvent::NetDrop {
                at,
                from,
                to,
                seq,
                reason,
            } => write!(f, "[{at}] net drop #{seq} {from} -> {to} ({reason})"),
            TraceEvent::NetPartition { at, detail } => write!(f, "[{at}] net {detail}"),
            TraceEvent::NetHeal { at } => write!(f, "[{at}] net heal"),
            TraceEvent::DiskRead {
                at,
                disk,
                start_sector,
                sectors,
            } => write!(f, "[{at}] {disk} read {start_sector}+{sectors}"),
            TraceEvent::DiskWrite {
                at,
                disk,
                start_sector,
                sectors,
            } => write!(f, "[{at}] {disk} write {start_sector}+{sectors}"),
            TraceEvent::DiskFsync { at, disk, ok } => {
                let status = if *ok { "ok" } else { "failed" };
                write!(f, "[{at}] {disk} fsync ({status})")
            }
            TraceEvent::DiskCrash {
                at,
                disk,
                persisted_sectors,
                lost_sectors,
                torn_byte,
            } => match torn_byte {
                Some(offset) => write!(
                    f,
                    "[{at}] {disk} crash (persisted={persisted_sectors}, lost={lost_sectors}, torn_byte={offset})"
                ),
                None => write!(
                    f,
                    "[{at}] {disk} crash (persisted={persisted_sectors}, lost={lost_sectors})"
                ),
            },
            TraceEvent::DiskError { at, disk, sector } => {
                write!(f, "[{at}] {disk} read error at sector {sector}")
            }
            TraceEvent::DiskCorrupt {
                at,
                disk,
                sector,
                byte_offset,
                bit,
            } => write!(
                f,
                "[{at}] {disk} corrupt sector {sector} byte {byte_offset} bit {bit}"
            ),
            TraceEvent::NodeStart { at, node } => write!(f, "[{at}] {node} start"),
            TraceEvent::NodeKill {
                at,
                node,
                aborted_tasks,
            } => write!(f, "[{at}] {node} kill (aborted={aborted_tasks})"),
            TraceEvent::NodeRestart { at, node } => write!(f, "[{at}] {node} restart"),
            TraceEvent::Buggify { at, site } => write!(f, "[{at}] buggify {site}"),
        }
    }
}

/// 64-bit FNV-1a hasher. Its output is stable forever, unlike `DefaultHasher`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fnv64 {
    state: u64,
}

impl Fnv64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;

    /// Creates a hasher in the initial state.
    pub const fn new() -> Self {
        Self {
            state: Self::OFFSET_BASIS,
        }
    }

    /// Feeds `bytes` into the hash.
    pub fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.state ^= u64::from(byte);
            self.state = self.state.wrapping_mul(Self::PRIME);
        }
    }

    /// Feeds `value` in little-endian byte order.
    pub fn write_u64(&mut self, value: u64) {
        self.write(&value.to_le_bytes());
    }

    /// Returns the current hash value.
    pub const fn finish(&self) -> u64 {
        self.state
    }
}

impl Default for Fnv64 {
    fn default() -> Self {
        Self::new()
    }
}

/// Returns the 64-bit FNV-1a hash of `bytes`.
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hasher = Fnv64::new();
    hasher.write(bytes);
    hasher.finish()
}

/// The runtime's trace state.
pub(crate) struct Trace {
    hasher: Fnv64,
    len: u64,
    events: Option<Vec<TraceEvent>>,
}

impl Trace {
    pub(crate) fn new(record_events: bool) -> Self {
        Self {
            hasher: Fnv64::new(),
            len: 0,
            events: record_events.then(Vec::new),
        }
    }

    pub(crate) fn push(&mut self, event: TraceEvent) {
        event.hash_into(&mut self.hasher);
        self.len += 1;
        if let Some(events) = &mut self.events {
            events.push(event);
        }
    }

    /// Like `push(TraceEvent::User { .. })`, but allocates only when recording.
    pub(crate) fn push_user(&mut self, at: Instant, task: Option<TaskId>, message: &str) {
        hash_user(&mut self.hasher, at, task, message);
        self.len += 1;
        if let Some(events) = &mut self.events {
            events.push(TraceEvent::User {
                at,
                task,
                message: message.to_owned(),
            });
        }
    }

    pub(crate) fn hash(&self) -> u64 {
        self.hasher.finish()
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    pub(crate) fn events(&self) -> Option<&[TraceEvent]> {
        self.events.as_deref()
    }
}

/// Records a user annotation in the current simulation's trace.
///
/// Annotations are hashed like scheduler events, so recording application
/// state (for example "committed index 7") makes [`crate::harness::check_determinism`]
/// catch application-level nondeterminism too.
///
/// # Panics
///
/// Panics outside a simulation.
pub fn record(message: &str) {
    context::current().record(message);
}

/// Where two traces first differ. See [`first_divergence`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Divergence {
    /// Index of the first differing event.
    pub index: usize,
    /// The event in the first trace, or `None` if that trace ended.
    pub left: Option<TraceEvent>,
    /// The event in the second trace, or `None` if that trace ended.
    pub right: Option<TraceEvent>,
}

impl fmt::Display for Divergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let show = |event: &Option<TraceEvent>| match event {
            Some(event) => event.to_string(),
            None => "<end of trace>".to_owned(),
        };
        write!(
            f,
            "traces diverge at event #{}:\n  first run:  {}\n  second run: {}",
            self.index,
            show(&self.left),
            show(&self.right)
        )
    }
}

/// Returns the first position where `left` and `right` differ, or `None` if
/// they are identical.
pub fn first_divergence(left: &[TraceEvent], right: &[TraceEvent]) -> Option<Divergence> {
    let index = left
        .iter()
        .zip(right)
        .position(|(a, b)| a != b)
        .unwrap_or(left.len().min(right.len()));
    if index == left.len() && index == right.len() {
        return None;
    }
    Some(Divergence {
        index,
        left: left.get(index).cloned(),
        right: right.get(index).cloned(),
    })
}

/// First line-level difference between two dumped trace files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceLineDivergence {
    /// 1-based line number of the first divergence.
    pub line: usize,
    /// Line from the first trace file, or `None` at EOF.
    pub left: Option<String>,
    /// Line from the second trace file, or `None` at EOF.
    pub right: Option<String>,
}

impl fmt::Display for TraceLineDivergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let l = self.left.as_deref().unwrap_or("<eof>");
        let r = self.right.as_deref().unwrap_or("<eof>");
        write!(
            f,
            "trace files diverge at line {}:\n  left:  {l}\n  right: {r}",
            self.line
        )
    }
}

/// Writes formatted trace events to `path`, one event per line.
///
/// Use only outside simulated code (e.g. from test harnesses or CLI tooling).
pub fn write_trace_file(path: &Path, events: &[TraceEvent]) -> io::Result<()> {
    let mut file = fs::File::create(path)?;
    for event in events {
        writeln!(file, "{event}")?;
    }
    Ok(())
}

/// Compares two trace files created by [`write_trace_file`], returning the
/// first divergent line or `None` if identical.
pub fn diff_trace_files(left: &Path, right: &Path) -> io::Result<Option<TraceLineDivergence>> {
    let a = fs::read_to_string(left)?;
    let b = fs::read_to_string(right)?;
    let lines_a: Vec<&str> = a.lines().collect();
    let lines_b: Vec<&str> = b.lines().collect();
    let max_len = lines_a.len().max(lines_b.len());
    for i in 0..max_len {
        let la = lines_a.get(i).copied();
        let lb = lines_b.get(i).copied();
        if la != lb {
            return Ok(Some(TraceLineDivergence {
                line: i + 1,
                left: la.map(str::to_owned),
                right: lb.map(str::to_owned),
            }));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv1a64_reference_vectors() {
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a64(b"foobar"), 0x8594_4171_f739_67e8);
    }

    #[test]
    fn push_user_hashes_like_push() {
        let mut a = Trace::new(false);
        let mut b = Trace::new(true);
        let at = Instant::from_nanos(5);
        a.push_user(at, Some(TaskId(3)), "hello");
        b.push(TraceEvent::User {
            at,
            task: Some(TaskId(3)),
            message: "hello".to_owned(),
        });
        assert_eq!(a.hash(), b.hash());
        assert_eq!(a.events(), None);
        assert_eq!(b.events().map(<[_]>::len), Some(1));
    }

    #[test]
    fn hash_distinguishes_event_kinds() {
        let at = Instant::ZERO;
        let mut a = Trace::new(false);
        let mut b = Trace::new(false);
        a.push(TraceEvent::Poll {
            at,
            task: TaskId(1),
        });
        b.push(TraceEvent::Complete {
            at,
            task: TaskId(1),
        });
        assert_ne!(a.hash(), b.hash());
    }

    #[test]
    fn divergence_finder() {
        let at = Instant::ZERO;
        let e = |n| TraceEvent::Poll {
            at,
            task: TaskId(n),
        };
        assert_eq!(first_divergence(&[e(1), e(2)], &[e(1), e(2)]), None);
        let d = first_divergence(&[e(1), e(2)], &[e(1), e(3)]).expect("differs");
        assert_eq!(d.index, 1);
        assert_eq!(d.left, Some(e(2)));
        let d = first_divergence(&[e(1)], &[e(1), e(3)]).expect("differs");
        assert!(d.to_string().contains("<end of trace>"));
        assert_eq!((d.index, d.left, d.right), (1, None, Some(e(3))));
    }
}
