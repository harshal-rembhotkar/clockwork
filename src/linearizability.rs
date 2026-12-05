//! History recording and linearizability checking for register/KV workloads.
//!
//! Records operation invocations and completions on virtual [`Instant`]s, then
//! checks whether there exists a sequential linearization consistent with
//! real-time (virtual-time) precedence. Operations are partitioned by key
//! before backtracking search with deterministic memoization.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::time::Instant;

/// A single key-value / register operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvOp<K, V> {
    /// Read the current value of `key`.
    Get {
        /// Target key.
        key: K,
    },
    /// Write `value` to `key`.
    Put {
        /// Target key.
        key: K,
        /// Value written.
        value: V,
    },
    /// Compare-and-swap `key` from `expected` to `new`.
    Cas {
        /// Target key.
        key: K,
        /// Expected current value.
        expected: Option<V>,
        /// Replacement value if `expected` matches.
        new: V,
    },
    /// Delete `key`.
    Delete {
        /// Target key.
        key: K,
    },
}

impl<K, V> KvOp<K, V> {
    /// Returns a reference to the key targeted by this operation.
    pub fn key(&self) -> &K {
        match self {
            KvOp::Get { key }
            | KvOp::Put { key, .. }
            | KvOp::Cas { key, .. }
            | KvOp::Delete { key } => key,
        }
    }
}

/// Return value observed by a client for a [`KvOp`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KvRet<V> {
    /// Result of [`KvOp::Get`].
    Value(Option<V>),
    /// Result of [`KvOp::Put`] or [`KvOp::Delete`].
    Ok,
    /// Result of [`KvOp::Cas`] (`true` if swapped).
    CasResult(bool),
}

/// One recorded client operation in a [`History`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryEntry<K, V> {
    /// Unique index within the history.
    pub id: usize,
    /// Client identifier.
    pub client: u64,
    /// Operation invoked.
    pub op: KvOp<K, V>,
    /// Virtual time when the client invoked the operation.
    pub invoked: Instant,
    /// Virtual time when the client observed completion, or `None` if
    /// indeterminate (e.g. timed out or client crashed).
    pub completed: Option<Instant>,
    /// Observed return value when `completed.is_some()`.
    pub result: Option<KvRet<V>>,
    /// Logical sequence number assigned on invocation (preserves happens-before
    /// even when virtual polls take zero nanoseconds).
    invoke_seq: u64,
    /// Logical sequence number assigned on completion.
    complete_seq: Option<u64>,
}

/// Records concurrent client operations for linearizability verification.
#[derive(Clone, Debug, Default)]
pub struct History<K, V> {
    entries: Vec<HistoryEntry<K, V>>,
    next_seq: u64,
}

impl<K, V> History<K, V> {
    /// Creates an empty history.
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            next_seq: 0,
        }
    }

    /// Records the invocation of `op` by `client` at `at`, returning its entry id.
    pub fn invoke(&mut self, client: u64, op: KvOp<K, V>, at: Instant) -> usize {
        let id = self.entries.len();
        let seq = self.next_seq;
        self.next_seq += 1;
        self.entries.push(HistoryEntry {
            id,
            client,
            op,
            invoked: at,
            completed: None,
            result: None,
            invoke_seq: seq,
            complete_seq: None,
        });
        id
    }

    /// Records the completion of entry `id` with `result` at `at`.
    ///
    /// # Panics
    ///
    /// Panics if `id` is invalid, already completed, or `at < invoked`.
    pub fn complete(&mut self, id: usize, result: KvRet<V>, at: Instant) {
        let seq = self.next_seq;
        self.next_seq += 1;
        let entry = &mut self.entries[id];
        assert!(
            entry.completed.is_none(),
            "clockwork: history entry {id} was already completed"
        );
        assert!(
            at >= entry.invoked,
            "clockwork: history completion time {at} precedes invocation {}",
            entry.invoked
        );
        entry.completed = Some(at);
        entry.result = Some(result);
        entry.complete_seq = Some(seq);
    }

    /// All recorded entries in invocation order.
    pub fn entries(&self) -> &[HistoryEntry<K, V>] {
        &self.entries
    }

    /// Number of recorded operations.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no operations were recorded.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Returned by [`check_linearizability`] when no valid linearization exists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinearizabilityError {
    /// Human-readable description of the non-linearizable key and history.
    pub message: String,
}

impl fmt::Display for LinearizabilityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for LinearizabilityError {}

/// Default upper bound on explored search states per key in
/// [`check_linearizability`].
pub const DEFAULT_MAX_SEARCH_STATES: usize = 100_000;

/// Checks whether `history` is linearizable with respect to sequential
/// register/KV semantics using [`DEFAULT_MAX_SEARCH_STATES`] per key.
///
/// Operations on distinct keys are independent and checked separately.
/// Incomplete operations (`completed == None`) may either take effect at any
/// point after their invocation or never take effect.
pub fn check_linearizability<K, V>(history: &History<K, V>) -> Result<(), LinearizabilityError>
where
    K: Ord + Clone + fmt::Debug,
    V: Ord + Clone + fmt::Debug,
{
    check_linearizability_with_budget(history, DEFAULT_MAX_SEARCH_STATES)
}

/// Like [`check_linearizability`], with an explicit per-key state-exploration
/// budget so heavily concurrent histories fail deterministically rather than
/// running unboundedly.
pub fn check_linearizability_with_budget<K, V>(
    history: &History<K, V>,
    max_states: usize,
) -> Result<(), LinearizabilityError>
where
    K: Ord + Clone + fmt::Debug,
    V: Ord + Clone + fmt::Debug,
{
    let mut by_key: BTreeMap<K, Vec<&HistoryEntry<K, V>>> = BTreeMap::new();
    for entry in history.entries() {
        by_key
            .entry(entry.op.key().clone())
            .or_default()
            .push(entry);
    }

    for (key, ops) in by_key {
        match is_key_linearizable(&ops, max_states) {
            SearchOutcome::Linearizable => {}
            SearchOutcome::NotLinearizable => {
                return Err(LinearizabilityError {
                    message: format!(
                        "history for key {key:?} ({} ops) is not linearizable: {ops:?}",
                        ops.len()
                    ),
                });
            }
            SearchOutcome::BudgetExhausted => {
                return Err(LinearizabilityError {
                    message: format!(
                        "linearizability search budget ({max_states} states) exhausted for key {key:?} ({} ops)",
                        ops.len()
                    ),
                });
            }
        }
    }
    Ok(())
}

enum SearchOutcome {
    Linearizable,
    NotLinearizable,
    BudgetExhausted,
}

fn apply_op<K, V>(state: &Option<V>, op: &KvOp<K, V>) -> (Option<V>, KvRet<V>)
where
    V: Eq + Clone,
{
    match op {
        KvOp::Get { .. } => (state.clone(), KvRet::Value(state.clone())),
        KvOp::Put { value, .. } => (Some(value.clone()), KvRet::Ok),
        KvOp::Cas { expected, new, .. } => {
            if state == expected {
                (Some(new.clone()), KvRet::CasResult(true))
            } else {
                (state.clone(), KvRet::CasResult(false))
            }
        }
        KvOp::Delete { .. } => (None, KvRet::Ok),
    }
}

fn is_key_linearizable<K, V>(ops: &[&HistoryEntry<K, V>], max_states: usize) -> SearchOutcome
where
    V: Ord + Clone,
{
    let n = ops.len();
    let mut used = vec![false; n];
    let mut visited: BTreeSet<(Vec<bool>, Option<V>)> = BTreeSet::new();
    let mut exhausted = false;
    if search(
        ops,
        &mut used,
        None,
        &mut visited,
        max_states,
        &mut exhausted,
    ) {
        SearchOutcome::Linearizable
    } else if exhausted {
        SearchOutcome::BudgetExhausted
    } else {
        SearchOutcome::NotLinearizable
    }
}

fn search<K, V>(
    ops: &[&HistoryEntry<K, V>],
    used: &mut Vec<bool>,
    state: Option<V>,
    visited: &mut BTreeSet<(Vec<bool>, Option<V>)>,
    max_states: usize,
    exhausted: &mut bool,
) -> bool
where
    V: Ord + Clone,
{
    if *exhausted {
        return false;
    }
    // Done once every *completed* operation has been linearized.
    let mut min_completed: Option<u64> = None;
    let mut any_remaining_completed = false;
    for (i, entry) in ops.iter().enumerate() {
        if !used[i]
            && let Some(done_seq) = entry.complete_seq
        {
            any_remaining_completed = true;
            min_completed = Some(match min_completed {
                Some(cur) => cur.min(done_seq),
                None => done_seq,
            });
        }
    }
    if !any_remaining_completed {
        return true;
    }

    if visited.len() >= max_states {
        *exhausted = true;
        return false;
    }
    let memo_key = (used.clone(), state.clone());
    if !visited.insert(memo_key) {
        return false;
    }

    let cutoff = min_completed.expect("clockwork: at least one completed op remains");
    for (i, entry) in ops.iter().enumerate() {
        if used[i] {
            continue;
        }
        // Real-time precedence: an op invoked after the earliest remaining
        // completion cannot linearize before it.
        if entry.invoke_seq > cutoff {
            continue;
        }
        let (next_state, ret) = apply_op(&state, &entry.op);
        if let Some(expected_ret) = &entry.result
            && &ret != expected_ret
        {
            continue;
        }
        // Incomplete reads have no side effects and cannot help explain later ops.
        if entry.completed.is_none() && matches!(entry.op, KvOp::Get { .. }) {
            continue;
        }
        used[i] = true;
        if search(ops, used, next_state, visited, max_states, exhausted) {
            return true;
        }
        used[i] = false;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequential_and_concurrent_valid_histories_pass() {
        let mut h = History::new();
        let a = h.invoke(
            1,
            KvOp::Put {
                key: "k",
                value: 1u64,
            },
            Instant::from_nanos(0),
        );
        let b = h.invoke(2, KvOp::Get { key: "k" }, Instant::from_nanos(5));
        h.complete(b, KvRet::Value(Some(1)), Instant::from_nanos(10));
        h.complete(a, KvRet::Ok, Instant::from_nanos(15));
        assert!(check_linearizability(&h).is_ok());
    }

    #[test]
    fn stale_read_after_completed_put_fails() {
        let mut h = History::new();
        let a = h.invoke(
            1,
            KvOp::Put {
                key: "k",
                value: 1u64,
            },
            Instant::from_nanos(0),
        );
        h.complete(a, KvRet::Ok, Instant::from_nanos(10));

        let b = h.invoke(2, KvOp::Get { key: "k" }, Instant::from_nanos(11));
        h.complete(b, KvRet::Value(None), Instant::from_nanos(20));

        assert!(check_linearizability(&h).is_err());
    }

    #[test]
    fn incomplete_put_may_take_effect_or_not() {
        let mut h = History::new();
        // Client 1 starts a Put that times out (incomplete), but it actually committed.
        let _a = h.invoke(
            1,
            KvOp::Put {
                key: "k",
                value: 99u64,
            },
            Instant::from_nanos(0),
        );
        let b = h.invoke(2, KvOp::Get { key: "k" }, Instant::from_nanos(5));
        h.complete(b, KvRet::Value(Some(99)), Instant::from_nanos(10));
        assert!(check_linearizability(&h).is_ok());
    }
}
