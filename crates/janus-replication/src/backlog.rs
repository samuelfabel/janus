//! Limited primary-side backlog of replication records with monotonic offsets.
//!
//! Stream identity is `(replication_epoch, offset)`. Offsets increment by one
//! per record accepted into the backlog. Capacity eviction drops the oldest
//! entries; a peer whose offset was evicted must full-sync.

use std::collections::VecDeque;

use janus_kernel::replication::ReplicationRecord;

/// Default backlog capacity in records (documented for operators).
pub const DEFAULT_BACKLOG_CAPACITY: usize = 1024;

/// Initial replication epoch for a freshly started primary (≥ 1).
pub const INITIAL_EPOCH: u64 = 1;

/// How the primary should catch a reconnecting replica up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncDecision {
    /// Send only backlog records with `offset > last_applied` (no snapshot).
    Partial,
    /// Delegate to full sync (domain snapshot) — epoch miss, eviction, or no offset.
    Full,
}

/// Bounded ring of `(offset, record)` on the primary / sink side.
#[derive(Debug, Clone)]
pub struct ReplicationBacklog {
    capacity: usize,
    epoch: u64,
    /// Next offset to assign (1-based; first record receives offset 1).
    next_offset: u64,
    entries: VecDeque<(u64, ReplicationRecord)>,
}

impl Default for ReplicationBacklog {
    fn default() -> Self {
        Self::new(DEFAULT_BACKLOG_CAPACITY)
    }
}

impl ReplicationBacklog {
    /// Create an empty backlog with the given capacity (at least 1) and epoch 1.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            epoch: INITIAL_EPOCH,
            next_offset: 1,
            entries: VecDeque::new(),
        }
    }

    /// Current replication epoch.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Capacity in records.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Offset of the last record accepted into the backlog, or `0` if none yet.
    pub fn tip_offset(&self) -> u64 {
        self.next_offset.saturating_sub(1)
    }

    /// Lowest offset still retained, if the backlog is non-empty.
    pub fn min_retained_offset(&self) -> Option<u64> {
        self.entries.front().map(|(o, _)| *o)
    }

    /// Number of retained records.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no records are retained.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Accept a record, assign the next monotonic offset, evict oldest if full.
    pub fn push(&mut self, record: ReplicationRecord) -> u64 {
        let offset = self.next_offset;
        self.next_offset = self.next_offset.saturating_add(1);
        if self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back((offset, record));
        offset
    }

    /// Decide PARTIAL vs FULL for a peer announcing `(peer_epoch, last_applied)`.
    ///
    /// `peer_epoch == 0` means the replica has no valid stream identity yet.
    pub fn decide_sync(&self, peer_epoch: u64, last_applied: u64) -> SyncDecision {
        if peer_epoch == 0 || peer_epoch != self.epoch {
            return SyncDecision::Full;
        }
        let tip = self.tip_offset();
        if last_applied > tip {
            return SyncDecision::Full;
        }
        if last_applied == tip {
            // Already caught up (empty delta) — still partial, no snapshot.
            return SyncDecision::Partial;
        }
        // Need every offset in (last_applied, tip] still in the backlog.
        let needed = last_applied.saturating_add(1);
        match self.min_retained_offset() {
            Some(min) if min <= needed => SyncDecision::Partial,
            Some(_) => SyncDecision::Full,
            None => SyncDecision::Full,
        }
    }

    /// Records with `offset > after_offset`, in order (clone for streaming).
    pub fn records_after(&self, after_offset: u64) -> Vec<(u64, ReplicationRecord)> {
        self.entries
            .iter()
            .filter(|(o, _)| *o > after_offset)
            .cloned()
            .collect()
    }

    /// After promotion: bump epoch from the previous stream, clear backlog, restart offsets.
    ///
    /// If `previous_epoch` is 0 (never synced), the new primary starts at [`INITIAL_EPOCH`].
    pub fn reset_after_promote(&mut self, previous_epoch: u64) {
        self.epoch = if previous_epoch == 0 {
            INITIAL_EPOCH
        } else {
            previous_epoch.saturating_add(1)
        };
        self.next_offset = 1;
        self.entries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(k: &str, v: &str) -> ReplicationRecord {
        ReplicationRecord::Set {
            key: k.as_bytes().to_vec(),
            value: v.as_bytes().to_vec(),
        }
    }

    #[test]
    fn offsets_are_monotonic_one_based() {
        let mut b = ReplicationBacklog::new(8);
        assert_eq!(b.epoch(), INITIAL_EPOCH);
        assert_eq!(b.push(set("a", "1")), 1);
        assert_eq!(b.push(set("b", "2")), 2);
        assert_eq!(b.push(set("c", "3")), 3);
        assert_eq!(b.tip_offset(), 3);
    }

    #[test]
    fn eviction_drops_oldest() {
        let mut b = ReplicationBacklog::new(2);
        b.push(set("a", "1"));
        b.push(set("b", "2"));
        b.push(set("c", "3"));
        assert_eq!(b.len(), 2);
        assert_eq!(b.min_retained_offset(), Some(2));
        assert_eq!(b.tip_offset(), 3);
    }

    #[test]
    fn partial_when_offset_still_in_backlog() {
        let mut b = ReplicationBacklog::new(8);
        b.push(set("a", "1"));
        b.push(set("b", "2"));
        b.push(set("c", "3"));
        assert_eq!(b.decide_sync(INITIAL_EPOCH, 1), SyncDecision::Partial);
        let delta = b.records_after(1);
        assert_eq!(delta.len(), 2);
        assert_eq!(delta[0].0, 2);
        assert_eq!(delta[1].0, 3);
    }

    #[test]
    fn full_when_offset_evicted() {
        let mut b = ReplicationBacklog::new(2);
        b.push(set("a", "1"));
        b.push(set("b", "2"));
        b.push(set("c", "3")); // evicts 1
        // Need offset 1 → Full (evicted). Need 2..=3 → Partial (still retained).
        assert_eq!(b.decide_sync(INITIAL_EPOCH, 0), SyncDecision::Full);
        assert_eq!(b.decide_sync(INITIAL_EPOCH, 1), SyncDecision::Partial);
        assert_eq!(b.decide_sync(INITIAL_EPOCH, 2), SyncDecision::Partial);
    }

    #[test]
    fn full_on_epoch_mismatch_or_missing() {
        let mut b = ReplicationBacklog::new(8);
        b.push(set("a", "1"));
        assert_eq!(b.decide_sync(0, 0), SyncDecision::Full);
        assert_eq!(b.decide_sync(99, 1), SyncDecision::Full);
    }

    #[test]
    fn caught_up_is_partial_empty_delta() {
        let mut b = ReplicationBacklog::new(8);
        b.push(set("a", "1"));
        assert_eq!(b.decide_sync(INITIAL_EPOCH, 1), SyncDecision::Partial);
        assert!(b.records_after(1).is_empty());
    }

    #[test]
    fn promote_bumps_epoch_and_clears() {
        let mut b = ReplicationBacklog::new(8);
        b.push(set("a", "1"));
        b.reset_after_promote(INITIAL_EPOCH);
        assert_eq!(b.epoch(), 2);
        assert_eq!(b.tip_offset(), 0);
        assert!(b.is_empty());
        assert_eq!(b.decide_sync(INITIAL_EPOCH, 1), SyncDecision::Full);
        assert_eq!(b.decide_sync(2, 0), SyncDecision::Partial);
    }

    #[test]
    fn promote_from_zero_starts_at_initial_epoch() {
        let mut b = ReplicationBacklog::new(4);
        b.reset_after_promote(0);
        assert_eq!(b.epoch(), INITIAL_EPOCH);
    }
}
