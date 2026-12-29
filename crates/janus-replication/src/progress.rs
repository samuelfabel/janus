//! Replica-side stream progress: last applied `(epoch, offset)`.

use std::sync::atomic::{AtomicU64, Ordering};

/// Shared progress announced in Hello frames and updated after apply / full sync.
#[derive(Debug, Default)]
pub struct ReplicaProgress {
    epoch: AtomicU64,
    last_applied: AtomicU64,
}

impl ReplicaProgress {
    /// Fresh replica with no valid stream identity (`epoch == 0`).
    pub fn new() -> Self {
        Self::default()
    }

    /// Current replication epoch (`0` = never synced).
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    /// Last successfully applied offset in the current epoch.
    pub fn last_applied(&self) -> u64 {
        self.last_applied.load(Ordering::SeqCst)
    }

    /// Adopt primary cut after a FULL sync reply + successful snapshot.
    pub fn adopt_cut(&self, epoch: u64, offset: u64) {
        self.epoch.store(epoch, Ordering::SeqCst);
        self.last_applied.store(offset, Ordering::SeqCst);
    }

    /// Advance after applying one incremental record (contiguous offsets).
    pub fn apply_next_record(&self) -> u64 {
        self.last_applied.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Snapshot for a Hello frame.
    pub fn hello_pair(&self) -> (u64, u64) {
        (
            self.epoch.load(Ordering::SeqCst),
            self.last_applied.load(Ordering::SeqCst),
        )
    }
}
