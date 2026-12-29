//! Domain commands — independent of RESP and transport.

/// A kernel command over opaque byte keys and values.
///
/// Borrowed keys/values are used so the protocol layer can pass buffer slices
/// without copying. Ownership can be introduced later if measured necessary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command<'a> {
    /// Store `value` under `key` (clears any previous TTL).
    Set { key: &'a [u8], value: &'a [u8] },
    /// Read the value for `key`.
    Get { key: &'a [u8] },
    /// Remove `key` if present.
    Delete { key: &'a [u8] },
    /// Set a TTL of `seconds` on an existing key (`0` = expire immediately).
    Expire { key: &'a [u8], seconds: u64 },
    /// Query remaining TTL for `key`.
    Ttl { key: &'a [u8] },
    /// Return an ordered page of keys starting at the numeric `cursor` offset.
    Scan { cursor: u64, count: usize },
    /// Synchronously persist the current store to the configured dbfile.
    Save,
    /// Enter transaction mode (subsequent commands are queued until Exec/Discard).
    Multi,
    /// Apply the queued transaction commands in order.
    Exec,
    /// Abort the transaction and clear the queue without applying.
    Discard,
    /// Return pedagogical server metrics (counters) as a text payload.
    Info,
    /// Return pedagogical recent command spans as a text payload.
    Traces,
    /// Check `password` against the configured `requirepass` (opaque bytes).
    Auth { password: &'a [u8] },
    /// Redis Cluster discovery subset: return the slot→endpoint map.
    ///
    /// Handled at the RESP protocol edge (map lives in composition); the Kernel
    /// never stores host:port.
    ClusterSlots,
    /// One-shot import bypass for the next keyed command (Redis `ASKING`).
    ///
    /// Handled at the RESP protocol edge as a per-connection flag; the Kernel
    /// never stores host:port.
    Asking,
    /// Wait until `numreplicas` peers have acked at least this connection's
    /// last write offset (or the primary tip), or until `timeout_ms` elapses.
    ///
    /// Semi-sync durability knob (Redis `WAIT` subset). Does not make the
    /// system strongly consistent. Not valid inside MULTI.
    Wait { numreplicas: u64, timeout_ms: u64 },
}
