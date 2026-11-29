//! The execution trace: a running fingerprint of everything the scheduler did
//! (ADR-009).
//!
//! Every spawn, poll, completion, abort, clock advance, and user [`record`]
//! updates a 64-bit FNV-1a hash. With `Config::record_trace` the full event
//! list is kept as well, so [`first_divergence`] can point at the exact step
//! where two runs of the same seed stopped agreeing.

use std::fmt;

use crate::context;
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
}

const TAG_SPAWN: u8 = 1;
const TAG_POLL: u8 = 2;
const TAG_COMPLETE: u8 = 3;
const TAG_ABORT: u8 = 4;
const TAG_ADVANCE: u8 = 5;
const TAG_USER: u8 = 6;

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
        }
    }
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
