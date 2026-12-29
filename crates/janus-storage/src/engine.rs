//! Storage engine trait: opaque byte keys and values, optional TTL.

use std::time::Instant;

use super::snapshot::SnapshotEntry;

/// A page of live keys in lexicographic byte order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyPage {
    /// Keys in this page. Values are not read or copied.
    pub keys: Vec<Vec<u8>>,
    /// Offset for the next page, or `0` when this page reaches the end.
    pub next_offset: u64,
}

/// Error returned when a key page request has an unsupported count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyPageError {
    /// The requested item count.
    pub count: usize,
}

impl std::fmt::Display for KeyPageError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "key page count must be between 1 and 1000 (got {})",
            self.count
        )
    }
}

impl std::error::Error for KeyPageError {}

/// Default number of keys returned by a page request.
pub const DEFAULT_KEY_PAGE_COUNT: usize = 10;
/// Largest number of keys returned by a page request.
pub const MAX_KEY_PAGE_COUNT: usize = 1000;

/// Result of querying remaining time-to-live for a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    /// Key absent or already expired (after lazy purge).
    Missing,
    /// Key present with no deadline.
    NoExpiry,
    /// Key present; time left until deadline.
    Remaining(std::time::Duration),
}

/// Pluggable key/value storage used by the kernel.
///
/// Keys and values are opaque byte sequences (including empty).
pub trait StorageEngine: Send {
    /// Returns a lexicographically ordered page of live keys without reading values.
    ///
    /// `offset` is a numeric zero-based offset. `count` must be in `1..=1000`.
    /// The next offset is zero when the returned page reaches the current end of
    /// the key set. Pages do not provide a snapshot across intervening mutations.
    fn keys_page(&mut self, offset: u64, count: usize) -> Result<KeyPage, KeyPageError>;

    /// Returns the value for `key`, if present and not expired.
    ///
    /// Expired keys are removed (lazy expire). The borrowed slice remains valid
    /// until the next `&mut self` call on this engine.
    fn get(&mut self, key: &[u8]) -> Option<&[u8]>;

    /// Stores an owned copy of `value` under `key`, replacing any previous value
    /// and clearing any previous TTL.
    fn set(&mut self, key: &[u8], value: &[u8]);

    /// Removes `key` if it exists and is not already expired.
    ///
    /// Returns `true` when a live value was removed, `false` when absent/expired.
    fn delete(&mut self, key: &[u8]) -> bool;

    /// Sets an absolute expiry deadline for a live key.
    ///
    /// Returns `false` if the key is missing or already expired (and purged).
    fn expire_at(&mut self, key: &[u8], deadline: Instant) -> bool;

    /// Remaining TTL for `key` (lazy-purges when expired).
    fn ttl(&mut self, key: &[u8]) -> Ttl;

    /// Current time from the engine's clock (for absolute deadlines).
    fn now(&self) -> Instant;

    /// Lazy-purges expired keys, then returns all live entries with remaining TTL in seconds.
    fn export_snapshot(&mut self) -> Vec<SnapshotEntry>;

    /// Replaces all storage state with `entries` (clear, then set + optional expire).
    fn import_snapshot(&mut self, entries: &[SnapshotEntry]);
}
