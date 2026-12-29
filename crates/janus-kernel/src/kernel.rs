//! Kernel: map domain [`Command`](janus_types::Command) to
//! [`Response`](janus_types::Response) via a [`StorageEngine`].

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use janus_storage::{
    engine::{KeyPageError, StorageEngine, Ttl, MAX_KEY_PAGE_COUNT},
    snapshot::{self, SnapshotEntry},
    store::SnapshotStore,
    wal::{unix_now_secs, WalRecord, WalWriter},
};
use janus_types::{Command, Response};

use crate::replication::{
    wait_for_replicas, ReplicationProgress, ReplicationRecord, ReplicationSink,
};
use crate::slot::{slot, SlotOwnership};

const ERR_SAVE_FAILED: &str = "ERR save failed";
const ERR_SAVE_DISABLED: &str = "ERR save disabled";
const ERR_WAL_APPEND_FAILED: &str = "ERR wal append failed";
const ERR_REPLICATION_FAILED: &str = "ERR replication failed";
const ERR_READONLY_REPLICA: &str = "READONLY You can't write against a read-only replica";
const ERR_MULTI_NESTED: &str = "ERR MULTI calls can not be nested";
const ERR_EXEC_WITHOUT_MULTI: &str = "ERR EXEC without MULTI";
const ERR_DISCARD_WITHOUT_MULTI: &str = "ERR DISCARD without MULTI";
const ERR_AUTH_INVALID_PASSWORD: &str = "ERR invalid password";
const ERR_AUTH_NOT_CONFIGURED: &str = "ERR AUTH called without any password configured";
const ERR_AUTH_IN_MULTI: &str = "ERR AUTH inside MULTI is not allowed";
/// Stable domain error when `WAIT` is issued inside MULTI (not queued).
pub const ERR_WAIT_IN_MULTI: &str = "ERR WAIT inside MULTI is not allowed";
/// Stable domain error when MULTI/EXEC keys hash to different slots (no host:port).
pub const ERR_CROSSSLOT: &str = "CROSSSLOT Keys in request don't hash to the same slot";
/// Stable domain miss when the key's slot is not owned locally (no host:port).
///
/// The RESP edge rewrites this into `-MOVED <slot> <endpoint>` when a slot map
/// is configured (see `janus_protocol::SlotEndpointMap`).
pub const ERR_SLOT_NOT_OWNED: &str = "ERR slot not owned";
/// Domain signal while a slot is MIGRATING and the key is absent locally.
///
/// The RESP edge rewrites this into `-ASK <slot> <endpoint>` (no host:port here).
pub const ERR_SLOT_MIGRATING: &str = "ERR slot migrating";

/// Owned domain command held in a MULTI queue (keys/values copied at enqueue).
#[derive(Debug, Clone, PartialEq, Eq)]
enum QueuedCommand {
    Set { key: Vec<u8>, value: Vec<u8> },
    Get { key: Vec<u8> },
    Delete { key: Vec<u8> },
    Expire { key: Vec<u8>, seconds: u64 },
    Ttl { key: Vec<u8> },
    Save,
    Info,
    Traces,
}

impl QueuedCommand {
    fn from_command(command: &Command<'_>) -> Self {
        match command {
            Command::Set { key, value } => QueuedCommand::Set {
                key: key.to_vec(),
                value: value.to_vec(),
            },
            Command::Get { key } => QueuedCommand::Get { key: key.to_vec() },
            Command::Delete { key } => QueuedCommand::Delete { key: key.to_vec() },
            Command::Expire { key, seconds } => QueuedCommand::Expire {
                key: key.to_vec(),
                seconds: *seconds,
            },
            Command::Ttl { key } => QueuedCommand::Ttl { key: key.to_vec() },
            Command::Save => QueuedCommand::Save,
            Command::Info => QueuedCommand::Info,
            Command::Traces => QueuedCommand::Traces,
            Command::Multi
            | Command::Exec
            | Command::Discard
            | Command::Auth { .. }
            | Command::Scan { .. } => {
                unreachable!("transaction control, AUTH, and SCAN are not queued")
            }
            Command::ClusterSlots | Command::Asking | Command::Wait { .. } => {
                unreachable!(
                    "transaction control, AUTH, CLUSTER SLOTS, ASKING, and WAIT are not queued"
                )
            }
        }
    }

    fn key(&self) -> Option<&[u8]> {
        match self {
            QueuedCommand::Set { key, .. }
            | QueuedCommand::Get { key }
            | QueuedCommand::Delete { key }
            | QueuedCommand::Expire { key, .. }
            | QueuedCommand::Ttl { key } => Some(key.as_slice()),
            QueuedCommand::Save | QueuedCommand::Info | QueuedCommand::Traces => None,
        }
    }
}

fn command_key<'a>(command: &Command<'a>) -> Option<&'a [u8]> {
    match command {
        Command::Set { key, .. }
        | Command::Get { key }
        | Command::Delete { key }
        | Command::Expire { key, .. }
        | Command::Ttl { key } => Some(*key),
        Command::Save
        | Command::Multi
        | Command::Exec
        | Command::Discard
        | Command::Scan { .. }
        | Command::Info
        | Command::Traces
        | Command::Auth { .. }
        | Command::ClusterSlots
        | Command::Asking
        | Command::Wait { .. } => None,
    }
}

/// `Some(ERR_CROSSSLOT)` when queued keyed commands span more than one slot.
fn cross_slot_error(queued: &[QueuedCommand]) -> Option<&'static str> {
    let mut seen: Option<u16> = None;
    for item in queued {
        let Some(key) = item.key() else {
            continue;
        };
        let key_slot = slot(key);
        match seen {
            None => seen = Some(key_slot),
            Some(existing) if existing != key_slot => return Some(ERR_CROSSSLOT),
            Some(_) => {}
        }
    }
    None
}

fn command_span_name(command: &Command<'_>) -> &'static str {
    match command {
        Command::Set { .. } => "SET",
        Command::Get { .. } => "GET",
        Command::Delete { .. } => "DELETE",
        Command::Expire { .. } => "EXPIRE",
        Command::Ttl { .. } => "TTL",
        Command::Scan { .. } => "SCAN",
        Command::Save => "SAVE",
        Command::Multi => "MULTI",
        Command::Exec => "EXEC",
        Command::Discard => "DISCARD",
        Command::Info => "INFO",
        Command::Traces => "TRACES",
        Command::Auth { .. } => "AUTH",
        Command::ClusterSlots => "CLUSTER",
        Command::Asking => "ASKING",
        Command::Wait { .. } => "WAIT",
    }
}

/// Permission level of an authenticated connection, chosen by the password used in AUTH.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Authenticated with `requirepass`: every command is allowed.
    Full,
    /// Authenticated with the read-only password: write commands are denied.
    ReadOnly,
}

/// `true` for commands that mutate the keyspace or persist it (`SET`, `DEL`,
/// `EXPIRE`, `SAVE`). Reads, metrics, tracing, transaction control and `AUTH`
/// are not writes.
pub fn is_write(command: &Command<'_>) -> bool {
    match command {
        Command::Set { .. } | Command::Delete { .. } | Command::Expire { .. } | Command::Save => {
            true
        }
        Command::Get { .. }
        | Command::Ttl { .. }
        | Command::Scan { .. }
        | Command::Info
        | Command::Traces
        | Command::Multi
        | Command::Exec
        | Command::Discard
        | Command::Auth { .. }
        | Command::ClusterSlots
        | Command::Asking
        | Command::Wait { .. } => false,
    }
}

/// Lock a shared kernel, recovering from poison via [`PoisonError::into_inner`](std::sync::PoisonError::into_inner).
///
/// The domain [`Kernel`] is single-threaded. Process-wide sharing uses
/// `Arc<Mutex<Kernel>>`; each [`Kernel::execute`] runs under this lock and
/// releases it before the next command on the same thread. A poisoned mutex is
/// recovered so a panicked holder does not abort the pedagogical server.
pub fn lock_kernel(mutex: &Mutex<Kernel>) -> MutexGuard<'_, Kernel> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Executes domain commands against a storage engine.
///
/// Storage is type-erased (`Box<dyn StorageEngine>`) so callers inject any
/// plugin behind the same Kernel. Share across threads with
/// `Arc<Mutex<Kernel>>` and [`lock_kernel`].
///
/// When a WAL is configured, successful `Set` / `Delete` / `Expire` mutations
/// are applied to storage first, then appended. If the append fails, the
/// storage mutation is **not** rolled back and the client receives
/// [`ERR_WAL_APPEND_FAILED`](ERR_WAL_APPEND_FAILED).
///
/// When a [`ReplicationSink`] is configured, the same successful mutations are
/// notified after the local apply (and after WAL when both are set). Sink
/// failure returns [`ERR_REPLICATION_FAILED`](ERR_REPLICATION_FAILED) without
/// rolling back the local mutation (same trade-off as WAL).
///
/// After [`Command::Multi`], subsequent domain commands are queued until
/// [`Command::Exec`] (apply in order) or [`Command::Discard`] (abort). Nested
/// `MULTI` is rejected.
///
/// Pedagogical metrics (`total_commands`, `keyspace_hits`, `keyspace_misses`)
/// live on the Kernel under the same `Mutex` as shared access. Commands that
/// only enqueue during MULTI do **not** increment `total_commands`; they count
/// when applied by Exec. [`Command::Info`] returns a text payload via
/// [`Response::Value`].
///
/// Pedagogical tracing uses a fixed-capacity ring buffer of spans (`id` +
/// command name). Queued MULTI commands do **not** record a span until Exec
/// applies them. [`Command::Traces`] returns a `# Traces` text payload via
/// [`Response::Value`].
///
/// An optional `requirepass` (see [`Kernel::with_requirepass`]) enables
/// [`Command::Auth`] checks. The Kernel only validates passwords; whether a
/// connection is authenticated is per-connection state owned by the Protocol
/// Instance, which queries [`Kernel::auth_required`]. `AUTH` is never queued:
/// inside MULTI it is rejected and the transaction stays open.
///
/// An optional read-only password (see [`Kernel::with_readonly_pass`]) is also
/// accepted by `AUTH`; [`Kernel::role_for`] maps a password to its [`Role`]
/// and [`is_write`] classifies commands so the Protocol Instance can deny
/// writes on read-only connections. With only a read-only password set, every
/// authenticated connection is read-only.
///
/// Composition may clear [`Kernel::accepts_writes`] on a replica so client
/// writes fail with [`READONLY`](ERR_READONLY_REPLICA) until promotion.
/// Replica-wire apply uses [`apply_replication_record`], which bypasses that
/// gate.
///
/// Composition may restrict [`Kernel::owned_slots`] for multi-shard layouts.
/// Keys outside the set fail with [`ERR_SLOT_NOT_OWNED`](ERR_SLOT_NOT_OWNED)
/// (no host:port). Default ownership is every slot (single-node).
///
/// During control-plane resharding, a slot may be marked **MIGRATING** (still
/// owned; absent keys signal [`ERR_SLOT_MIGRATING`](ERR_SLOT_MIGRATING)) or
/// **IMPORTING** (not stably owned; one command is allowed when the RESP edge
/// passes `asking`). Endpoints stay at the protocol / control-plane edge.
pub struct Kernel {
    storage: Box<dyn StorageEngine>,
    requirepass: Option<Vec<u8>>,
    readonly_pass: Option<Vec<u8>>,
    store: Option<Box<dyn SnapshotStore>>,
    wal: Option<WalWriter>,
    replication: Option<Box<dyn ReplicationSink>>,
    /// Injected peer-ack / tip view for [`Command::Wait`] (composition-owned).
    progress: Option<Arc<dyn ReplicationProgress>>,
    /// When `false`, client write commands are rejected (replica / demoted node).
    accepts_writes: bool,
    /// Slots this node owns (default: all 16384).
    owned_slots: SlotOwnership,
    /// Slots leaving this node (still in [`owned_slots`] until finish).
    migrating_slots: HashSet<u16>,
    /// Slots arriving on this node (not yet in [`owned_slots`]).
    importing_slots: HashSet<u16>,
    in_multi: bool,
    multi_queue: Vec<QueuedCommand>,
    total_commands: u64,
    keyspace_hits: u64,
    keyspace_misses: u64,
    next_span_id: u64,
    spans: VecDeque<TraceSpan>,
}

/// One pedagogical span: monotonic id + stable ASCII command name.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TraceSpan {
    id: u64,
    cmd: &'static str,
}

const TRACE_CAPACITY: usize = 64;

impl Kernel {
    /// Creates a kernel bound to `storage` with persistence disabled.
    pub fn new(storage: impl StorageEngine + 'static) -> Self {
        Self::from_boxed(Box::new(storage))
    }

    /// Creates a kernel from an already type-erased storage plugin (composition root).
    pub fn from_boxed(storage: Box<dyn StorageEngine>) -> Self {
        Kernel {
            storage,
            requirepass: None,
            readonly_pass: None,
            store: None,
            wal: None,
            replication: None,
            progress: None,
            accepts_writes: true,
            owned_slots: SlotOwnership::all(),
            migrating_slots: HashSet::new(),
            importing_slots: HashSet::new(),
            in_multi: false,
            multi_queue: Vec::new(),
            total_commands: 0,
            keyspace_hits: 0,
            keyspace_misses: 0,
            next_span_id: 0,
            spans: VecDeque::new(),
        }
    }

    /// Creates a kernel with an injected snapshot store (`--dbfile`).
    pub fn with_store(
        storage: impl StorageEngine + 'static,
        store: Box<dyn SnapshotStore>,
    ) -> Self {
        Self::from_boxed_with_store(Box::new(storage), store)
    }

    /// Type-erased storage + snapshot store (composition root).
    pub fn from_boxed_with_store(
        storage: Box<dyn StorageEngine>,
        store: Box<dyn SnapshotStore>,
    ) -> Self {
        Kernel {
            storage,
            requirepass: None,
            readonly_pass: None,
            store: Some(store),
            wal: None,
            replication: None,
            progress: None,
            accepts_writes: true,
            owned_slots: SlotOwnership::all(),
            migrating_slots: HashSet::new(),
            importing_slots: HashSet::new(),
            in_multi: false,
            multi_queue: Vec::new(),
            total_commands: 0,
            keyspace_hits: 0,
            keyspace_misses: 0,
            next_span_id: 0,
            spans: VecDeque::new(),
        }
    }

    /// Creates a kernel with an append-only WAL (`--wal`).
    pub fn with_wal(storage: impl StorageEngine + 'static, wal: WalWriter) -> Self {
        Self::from_boxed_with_wal(Box::new(storage), wal)
    }

    /// Type-erased storage + WAL (composition root).
    pub fn from_boxed_with_wal(storage: Box<dyn StorageEngine>, wal: WalWriter) -> Self {
        Kernel {
            storage,
            requirepass: None,
            readonly_pass: None,
            store: None,
            wal: Some(wal),
            replication: None,
            progress: None,
            accepts_writes: true,
            owned_slots: SlotOwnership::all(),
            migrating_slots: HashSet::new(),
            importing_slots: HashSet::new(),
            in_multi: false,
            multi_queue: Vec::new(),
            total_commands: 0,
            keyspace_hits: 0,
            keyspace_misses: 0,
            next_span_id: 0,
            spans: VecDeque::new(),
        }
    }

    /// Primary with a replication sink (pedagogical Phase 10).
    pub fn with_replica(
        storage: impl StorageEngine + 'static,
        sink: Box<dyn ReplicationSink>,
    ) -> Self {
        Self::from_boxed_with_replica(Box::new(storage), sink)
    }

    /// Type-erased storage + replication sink.
    pub fn from_boxed_with_replica(
        storage: Box<dyn StorageEngine>,
        sink: Box<dyn ReplicationSink>,
    ) -> Self {
        Kernel {
            storage,
            requirepass: None,
            readonly_pass: None,
            store: None,
            wal: None,
            replication: Some(sink),
            progress: None,
            accepts_writes: true,
            owned_slots: SlotOwnership::all(),
            migrating_slots: HashSet::new(),
            importing_slots: HashSet::new(),
            in_multi: false,
            multi_queue: Vec::new(),
            total_commands: 0,
            keyspace_hits: 0,
            keyspace_misses: 0,
            next_span_id: 0,
            spans: VecDeque::new(),
        }
    }

    /// Attach a replication sink after composition (for example primary + WAL).
    ///
    /// Does not change when the Kernel calls `replicate` — only which sink receives
    /// records after successful Set / Delete / Expire.
    pub fn with_replication(mut self, sink: Box<dyn ReplicationSink>) -> Self {
        self.replication = Some(sink);
        self
    }

    /// Attach a replication progress view for [`Command::Wait`] (I4: no sockets).
    pub fn with_replication_progress(mut self, progress: Arc<dyn ReplicationProgress>) -> Self {
        self.progress = Some(progress);
        self
    }

    /// Shared progress handle for protocol-edge WAIT loops (lock released while waiting).
    pub fn replication_progress(&self) -> Option<Arc<dyn ReplicationProgress>> {
        self.progress.clone()
    }

    /// Current primary tip offset (`0` when no progress is injected).
    pub fn tip_offset(&self) -> u64 {
        self.progress.as_ref().map(|p| p.tip_offset()).unwrap_or(0)
    }

    /// Whether this Kernel is inside a MULTI transaction.
    pub fn in_multi(&self) -> bool {
        self.in_multi
    }

    /// Whether client write commands are accepted (`true` for primary / single-node).
    pub fn accepts_writes(&self) -> bool {
        self.accepts_writes
    }

    /// Enable or deny client writes (composition-owned node role flag).
    ///
    /// Replica-wire apply via [`apply_replication_record`] ignores this flag.
    pub fn set_accepts_writes(&mut self, accepts: bool) {
        self.accepts_writes = accepts;
    }

    /// Builder: start as a read-only replica for client writes.
    pub fn with_accepts_writes(mut self, accepts: bool) -> Self {
        self.accepts_writes = accepts;
        self
    }

    /// Slots this Kernel owns (default: all 16384).
    pub fn owned_slots(&self) -> &SlotOwnership {
        &self.owned_slots
    }

    /// Replace local slot ownership (composition-owned; no host:port).
    pub fn set_owned_slots(&mut self, ownership: SlotOwnership) {
        self.owned_slots = ownership;
    }

    /// Builder: restrict which slots this Kernel owns.
    pub fn with_owned_slots(mut self, ownership: SlotOwnership) -> Self {
        self.owned_slots = ownership;
        self
    }

    /// Mark `slot` as MIGRATING on the source (must already be owned).
    pub fn begin_migrating(&mut self, slot: u16) {
        if self.owned_slots.contains(slot) {
            self.migrating_slots.insert(slot);
            self.importing_slots.remove(&slot);
        }
    }

    /// Mark `slot` as IMPORTING on the destination (not stably owned yet).
    pub fn begin_importing(&mut self, slot: u16) {
        if !self.owned_slots.contains(slot) {
            self.importing_slots.insert(slot);
            self.migrating_slots.remove(&slot);
        }
    }

    /// Finish migration on the **source**: drop ownership and clear MIGRATING.
    ///
    /// Live keys hashing to `slot` are deleted locally after the filtered
    /// export has been applied on the destination.
    pub fn finish_migrate_source(&mut self, slot: u16) {
        self.migrating_slots.remove(&slot);
        for entry in self.export_slot(slot) {
            let _ = self.storage.delete(&entry.key);
        }
        self.owned_slots.remove(slot);
    }

    /// Finish migration on the **destination**: take stable ownership and clear IMPORTING.
    pub fn finish_migrate_destination(&mut self, slot: u16) {
        self.importing_slots.remove(&slot);
        self.owned_slots.insert(slot);
    }

    /// `true` when `slot` is in the MIGRATING set.
    pub fn is_migrating(&self, slot: u16) -> bool {
        self.migrating_slots.contains(&slot)
    }

    /// `true` when `slot` is in the IMPORTING set.
    pub fn is_importing(&self, slot: u16) -> bool {
        self.importing_slots.contains(&slot)
    }

    /// Export live entries whose keys hash to `slot` (filtered snapshot path).
    pub fn export_slot(&mut self, target_slot: u16) -> Vec<SnapshotEntry> {
        self.storage
            .export_snapshot()
            .into_iter()
            .filter(|e| slot(&e.key) == target_slot)
            .collect()
    }

    /// Merge-import slot entries (does not clear unrelated keys).
    pub fn import_slot_entries(&mut self, entries: &[SnapshotEntry]) {
        for entry in entries {
            self.storage.set(&entry.key, &entry.value);
            if let Some(secs) = entry.ttl_secs {
                let deadline = self.storage.now() + Duration::from_secs(secs);
                let _ = self.storage.expire_at(&entry.key, deadline);
            }
        }
    }

    /// Like [`execute`](Self::execute), but allow one keyed command against an IMPORTING slot.
    pub fn execute_asking(&mut self, command: &Command<'_>) -> Response {
        self.execute_inner(command, true)
    }

    /// Drop the replication sink (demoted / standalone node no longer pushes).
    pub fn clear_replication(&mut self) {
        self.replication = None;
    }

    /// Requires `password` for [`Command::Auth`]. Without this call the
    /// Kernel has no requirepass and the server stays open (default).
    pub fn with_requirepass(mut self, password: impl Into<Vec<u8>>) -> Self {
        self.requirepass = Some(password.into());
        self
    }

    /// Accepts `password` in [`Command::Auth`] as a [`Role::ReadOnly`] login.
    /// When it equals `requirepass`, [`Role::Full`] wins.
    pub fn with_readonly_pass(mut self, password: impl Into<Vec<u8>>) -> Self {
        self.readonly_pass = Some(password.into());
        self
    }

    /// `true` when any password is configured and connections must AUTH first.
    pub fn auth_required(&self) -> bool {
        self.requirepass.is_some() || self.readonly_pass.is_some()
    }

    /// Role granted by `password`, or `None` when it matches no configured password.
    pub fn role_for(&self, password: &[u8]) -> Option<Role> {
        if self.requirepass.as_deref() == Some(password) {
            Some(Role::Full)
        } else if self.readonly_pass.as_deref() == Some(password) {
            Some(Role::ReadOnly)
        } else {
            None
        }
    }

    /// Mutable access to the bound storage (tests).
    #[cfg(test)]
    #[allow(dead_code)]
    pub fn storage_mut(&mut self) -> &mut dyn StorageEngine {
        self.storage.as_mut()
    }

    /// Runs `command` and returns a domain response (no RESP bytes).
    pub fn execute(&mut self, command: &Command<'_>) -> Response {
        self.execute_inner(command, false)
    }

    fn execute_inner(&mut self, command: &Command<'_>, asking: bool) -> Response {
        if !self.accepts_writes && is_write(command) {
            self.total_commands = self.total_commands.saturating_add(1);
            self.record_span(command_span_name(command));
            return Response::Error(ERR_READONLY_REPLICA.to_string());
        }
        match command {
            Command::Asking => {
                // Domain no-op; the RESP edge owns the one-shot connection flag.
                self.total_commands = self.total_commands.saturating_add(1);
                self.record_span("ASKING");
                Response::Empty
            }
            Command::Multi => {
                self.total_commands = self.total_commands.saturating_add(1);
                self.record_span("MULTI");
                if self.in_multi {
                    return Response::Error(ERR_MULTI_NESTED.to_string());
                }
                self.in_multi = true;
                self.multi_queue.clear();
                Response::Empty
            }
            Command::Exec => {
                self.total_commands = self.total_commands.saturating_add(1);
                self.record_span("EXEC");
                if !self.in_multi {
                    return Response::Error(ERR_EXEC_WITHOUT_MULTI.to_string());
                }
                self.in_multi = false;
                let queued = std::mem::take(&mut self.multi_queue);
                if let Some(msg) = cross_slot_error(&queued) {
                    return Response::Error(msg.to_string());
                }
                let mut results = Vec::with_capacity(queued.len());
                for item in queued {
                    results.push(self.apply_queued(item, false));
                }
                Response::Array(results)
            }
            Command::Discard => {
                self.total_commands = self.total_commands.saturating_add(1);
                self.record_span("DISCARD");
                if !self.in_multi {
                    return Response::Error(ERR_DISCARD_WITHOUT_MULTI.to_string());
                }
                self.in_multi = false;
                self.multi_queue.clear();
                Response::Empty
            }
            Command::Auth { .. } if self.in_multi => {
                self.total_commands = self.total_commands.saturating_add(1);
                self.record_span("AUTH");
                Response::Error(ERR_AUTH_IN_MULTI.to_string())
            }
            // SCAN is an immediate read and must leave the transaction queue untouched.
            Command::Scan { .. } => self.execute_immediate(command, asking),
            Command::Wait { .. } if self.in_multi => {
                self.total_commands = self.total_commands.saturating_add(1);
                self.record_span("WAIT");
                Response::Error(ERR_WAIT_IN_MULTI.to_string())
            }
            other if self.in_multi => {
                // Queued commands do not bump total_commands until Exec applies them.
                self.multi_queue.push(QueuedCommand::from_command(other));
                Response::Queued
            }
            other => self.execute_immediate(other, asking),
        }
    }

    fn apply_queued(&mut self, queued: QueuedCommand, asking: bool) -> Response {
        match queued {
            QueuedCommand::Set { key, value } => self.execute_immediate(
                &Command::Set {
                    key: key.as_slice(),
                    value: value.as_slice(),
                },
                asking,
            ),
            QueuedCommand::Get { key } => self.execute_immediate(
                &Command::Get {
                    key: key.as_slice(),
                },
                asking,
            ),
            QueuedCommand::Delete { key } => self.execute_immediate(
                &Command::Delete {
                    key: key.as_slice(),
                },
                asking,
            ),
            QueuedCommand::Expire { key, seconds } => self.execute_immediate(
                &Command::Expire {
                    key: key.as_slice(),
                    seconds,
                },
                asking,
            ),
            QueuedCommand::Ttl { key } => self.execute_immediate(
                &Command::Ttl {
                    key: key.as_slice(),
                },
                asking,
            ),
            QueuedCommand::Save => self.execute_immediate(&Command::Save, asking),
            QueuedCommand::Info => self.execute_immediate(&Command::Info, asking),
            QueuedCommand::Traces => self.execute_immediate(&Command::Traces, asking),
        }
    }

    fn execute_immediate(&mut self, command: &Command<'_>, asking: bool) -> Response {
        self.total_commands = self.total_commands.saturating_add(1);
        self.record_span(command_span_name(command));
        if let Some(key) = command_key(command) {
            let key_slot = slot(key);
            if self.owned_slots.contains(key_slot) {
                if self.migrating_slots.contains(&key_slot) && self.storage.get(key).is_none() {
                    // Absent key on a MIGRATING slot → edge rewrites to -ASK.
                    return Response::Error(ERR_SLOT_MIGRATING.to_string());
                }
            } else if !(asking && self.importing_slots.contains(&key_slot)) {
                return Response::Error(ERR_SLOT_NOT_OWNED.to_string());
            }
        }
        match command {
            Command::Set { key, value } => {
                self.storage.set(key, value);
                if let Err(()) = self.append_wal(&WalRecord::Set {
                    key: key.to_vec(),
                    value: value.to_vec(),
                }) {
                    return Response::Error(ERR_WAL_APPEND_FAILED.to_string());
                }
                if let Err(()) = self.replicate(&ReplicationRecord::Set {
                    key: key.to_vec(),
                    value: value.to_vec(),
                }) {
                    return Response::Error(ERR_REPLICATION_FAILED.to_string());
                }
                Response::Empty
            }
            Command::Get { key } => {
                let value = self.storage.get(key).map(|v| v.to_vec());
                if value.is_some() {
                    self.keyspace_hits = self.keyspace_hits.saturating_add(1);
                } else {
                    self.keyspace_misses = self.keyspace_misses.saturating_add(1);
                }
                Response::Value(value)
            }
            Command::Delete { key } => {
                let deleted = self.storage.delete(key);
                if deleted {
                    if let Err(()) = self.append_wal(&WalRecord::Delete { key: key.to_vec() }) {
                        return Response::Error(ERR_WAL_APPEND_FAILED.to_string());
                    }
                    if let Err(()) =
                        self.replicate(&ReplicationRecord::Delete { key: key.to_vec() })
                    {
                        return Response::Error(ERR_REPLICATION_FAILED.to_string());
                    }
                }
                Response::Deleted(deleted)
            }
            Command::Expire { key, seconds } => {
                // seconds == 0 → deadline == now → expires on next access (deadline <= now).
                let deadline = self.storage.now() + Duration::from_secs(*seconds);
                let ok = self.storage.expire_at(key, deadline);
                if ok {
                    let deadline_unix_secs = unix_now_secs().saturating_add(*seconds);
                    if let Err(()) = self.append_wal(&WalRecord::Expire {
                        key: key.to_vec(),
                        deadline_unix_secs,
                    }) {
                        return Response::Error(ERR_WAL_APPEND_FAILED.to_string());
                    }
                    if let Err(()) = self.replicate(&ReplicationRecord::Expire {
                        key: key.to_vec(),
                        seconds: *seconds,
                    }) {
                        return Response::Error(ERR_REPLICATION_FAILED.to_string());
                    }
                    Response::Integer(1)
                } else {
                    Response::Integer(0)
                }
            }
            Command::Ttl { key } => {
                let code = match self.storage.ttl(key) {
                    Ttl::Missing => -2,
                    Ttl::NoExpiry => -1,
                    Ttl::Remaining(d) => d.as_secs() as i64,
                };
                Response::Integer(code)
            }
            Command::Scan { cursor, count } => {
                if !(1..=MAX_KEY_PAGE_COUNT).contains(count) {
                    return Response::Error(KeyPageError { count: *count }.to_string());
                }
                match self.storage.keys_page(*cursor, *count) {
                    Ok(page) => Response::Array(vec![
                        Response::Value(Some(page.next_offset.to_string().into_bytes())),
                        Response::Array(
                            page.keys
                                .into_iter()
                                .map(|key| Response::Value(Some(key)))
                                .collect(),
                        ),
                    ]),
                    Err(error) => Response::Error(error.to_string()),
                }
            }
            Command::Save => self.save(),
            Command::Info => Response::Value(Some(self.format_info())),
            Command::Traces => Response::Value(Some(self.format_traces())),
            Command::Auth { password } => self.auth(password),
            // Discovery is composition-owned; Protocol answers CLUSTER SLOTS from
            // the slot map. Reaching the Kernel means no map was wired.
            Command::ClusterSlots => Response::Error("ERR slot map not configured".to_string()),
            // ASKING is handled in execute_inner / at the RESP edge.
            Command::Asking => Response::Empty,
            Command::Wait {
                numreplicas,
                timeout_ms,
            } => {
                // Prefer the RESP edge wait loop (releases the Kernel mutex).
                // Direct Kernel::execute still supports a single-shot / timed poll
                // against the injected progress handle (target = tip when no
                // connection-local offset is available).
                let target = self.tip_offset();
                Response::Integer(wait_for_replicas(
                    self.progress.as_ref(),
                    *numreplicas,
                    *timeout_ms,
                    target,
                ))
            }
            Command::Multi | Command::Exec | Command::Discard => {
                unreachable!("transaction control handled in execute")
            }
        }
    }

    /// Stable ASCII metrics payload for [`Command::Info`].
    fn format_info(&self) -> Vec<u8> {
        format!(
            "# Stats\n\
             total_commands:{}\n\
             keyspace_hits:{}\n\
             keyspace_misses:{}\n",
            self.total_commands, self.keyspace_hits, self.keyspace_misses
        )
        .into_bytes()
    }

    /// Stable ASCII span dump for [`Command::Traces`] (`# Traces` + `id cmd` lines).
    fn format_traces(&self) -> Vec<u8> {
        let mut out = String::from("# Traces\n");
        for span in &self.spans {
            out.push_str(&format!("{} {}\n", span.id, span.cmd));
        }
        out.into_bytes()
    }

    fn record_span(&mut self, cmd: &'static str) {
        self.next_span_id = self.next_span_id.saturating_add(1);
        if self.spans.len() == TRACE_CAPACITY {
            self.spans.pop_front();
        }
        self.spans.push_back(TraceSpan {
            id: self.next_span_id,
            cmd,
        });
    }

    fn append_wal(&mut self, record: &WalRecord) -> Result<(), ()> {
        let Some(wal) = self.wal.as_mut() else {
            return Ok(());
        };
        wal.append(record).map_err(|_| ())
    }

    fn replicate(&mut self, record: &ReplicationRecord) -> Result<(), ()> {
        let Some(mut sink) = self.replication.take() else {
            return Ok(());
        };
        let mut result = sink.replicate(record);
        if result.is_err() && sink.needs_snapshot_bootstrap() {
            let bytes = self.export_replication_snapshot();
            result = sink.send_snapshot(&bytes);
        }
        self.replication = Some(sink);
        result
    }

    fn auth(&self, password: &[u8]) -> Response {
        if !self.auth_required() {
            return Response::Error(ERR_AUTH_NOT_CONFIGURED.to_string());
        }
        match self.role_for(password) {
            Some(_) => Response::Empty,
            None => Response::Error(ERR_AUTH_INVALID_PASSWORD.to_string()),
        }
    }

    fn save(&mut self) -> Response {
        let Some(store) = self.store.as_ref() else {
            return Response::Error(ERR_SAVE_DISABLED.to_string());
        };
        let entries = self.storage.export_snapshot();
        let bytes = snapshot::encode(&entries);
        match store.save(&bytes) {
            Ok(()) => Response::Empty,
            Err(_) => Response::Error(ERR_SAVE_FAILED.to_string()),
        }
    }
}

/// Apply a replication record on a replica kernel (no sink required).
///
/// Maps each [`ReplicationRecord`] to the matching domain mutation and applies
/// it even when [`Kernel::accepts_writes`] is `false` (client writes stay
/// denied until promotion). Expire deadlines are relative to the replica's
/// `storage.now()` at apply time.
pub fn apply_replication_record(kernel: &mut Kernel, record: &ReplicationRecord) -> Response {
    match record {
        ReplicationRecord::Set { key, value } => kernel.execute_immediate(
            &Command::Set {
                key: key.as_slice(),
                value: value.as_slice(),
            },
            false,
        ),
        ReplicationRecord::Delete { key } => kernel.execute_immediate(
            &Command::Delete {
                key: key.as_slice(),
            },
            false,
        ),
        ReplicationRecord::Expire { key, seconds } => kernel.execute_immediate(
            &Command::Expire {
                key: key.as_slice(),
                seconds: *seconds,
            },
            false,
        ),
    }
}

/// Decode a domain snapshot and replace replica storage.
///
/// Decode runs before import so a truncated or invalid blob leaves existing
/// storage untouched (no silent partial apply).
pub fn apply_bootstrap_snapshot(
    kernel: &mut Kernel,
    bytes: &[u8],
) -> Result<(), snapshot::SnapshotError> {
    let entries = snapshot::decode(bytes)?;
    kernel.storage.import_snapshot(&entries);
    Ok(())
}

impl Kernel {
    /// Export live storage as `JANUSNAP` bytes for replica full sync.
    ///
    /// Uses the same codec as local `SAVE`, but the bytes are a replication
    /// payload — not a requirement to read the operator's on-disk SAVE file.
    pub fn export_replication_snapshot(&mut self) -> Vec<u8> {
        snapshot::encode(&self.storage.export_snapshot())
    }

    /// Full-sync handoff: export domain snapshot and send it on the sink.
    ///
    /// Consistency policy: the caller holds exclusive Kernel access for the
    /// duration of export + `send_snapshot`, so client writes are paused for
    /// the handoff. After this returns, incremental `replicate` calls catch
    /// the replica up. Does not read or write the local SAVE file path.
    pub fn bootstrap_replica(&mut self) -> Result<(), ()> {
        let bytes = self.export_replication_snapshot();
        let sink = self.replication.as_mut().ok_or(())?;
        sink.send_snapshot(&bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        path::PathBuf,
        sync::{Arc, Barrier, Mutex},
        thread,
    };

    use crate::replication::FakeReplicationSink;
    use janus_storage::{
        clock::FakeClock,
        engine::Ttl,
        memory::MemoryStorageEngine,
        snapshot::decode,
        store::{boot_load, FileSnapshotStore, SnapshotStore},
        wal::{boot_wal, replay as replay_wal, WalWriter},
    };

    const KEY: &[u8] = b"key";
    const VALUE: &[u8] = b"value1";
    const VALUE2: &[u8] = b"value2";

    fn kernel_with_fake_clock() -> (Kernel, FakeClock) {
        let clock = FakeClock::new();
        let kernel = Kernel::new(MemoryStorageEngine::with_clock(clock.clone()));
        (kernel, clock)
    }

    fn temp_dbfile(name: &str) -> PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "janus-f302-{}-{}-{name}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        path
    }

    fn temp_wal(label: &str) -> PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "janus-f402-{}-{}-{label}.wal",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn set_then_get_roundtrip() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        let set = kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(set, Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE.to_vec()))
        );
    }

    #[test]
    fn get_miss_returns_value_none() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(None)
        );
    }

    #[test]
    fn scan_returns_ordered_pages_with_decimal_cursor() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        for key in [b"c".as_slice(), b"a".as_slice(), b"b".as_slice()] {
            kernel.execute(&Command::Set { key, value: b"v" });
        }

        assert_eq!(
            kernel.execute(&Command::Scan {
                cursor: 0,
                count: 2,
            }),
            Response::Array(vec![
                Response::Value(Some(b"2".to_vec())),
                Response::Array(vec![
                    Response::Value(Some(b"a".to_vec())),
                    Response::Value(Some(b"b".to_vec())),
                ]),
            ])
        );
        assert_eq!(
            kernel.execute(&Command::Scan {
                cursor: 2,
                count: 2,
            }),
            Response::Array(vec![
                Response::Value(Some(b"0".to_vec())),
                Response::Array(vec![Response::Value(Some(b"c".to_vec()))]),
            ])
        );
    }

    #[test]
    fn scan_empty_and_past_end_pages_have_zero_cursor() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        let empty_page = Response::Array(vec![
            Response::Value(Some(b"0".to_vec())),
            Response::Array(Vec::new()),
        ]);
        assert_eq!(
            kernel.execute(&Command::Scan {
                cursor: 0,
                count: 10,
            }),
            empty_page
        );

        kernel.execute(&Command::Set {
            key: b"only",
            value: b"value",
        });
        assert_eq!(
            kernel.execute(&Command::Scan {
                cursor: u64::MAX,
                count: 10,
            }),
            empty_page
        );
    }

    #[test]
    fn scan_rejects_count_outside_supported_range() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            kernel.execute(&Command::Scan {
                cursor: 0,
                count: 0,
            }),
            Response::Error("key page count must be between 1 and 1000 (got 0)".into())
        );
        assert_eq!(
            kernel.execute(&Command::Scan {
                cursor: 0,
                count: 1001,
            }),
            Response::Error("key page count must be between 1 and 1000 (got 1001)".into())
        );
    }

    #[test]
    fn scan_does_not_change_values_ttls_or_transaction_queue() {
        let (mut kernel, _) = kernel_with_fake_clock();
        kernel.execute(&Command::Set {
            key: b"{scan}existing",
            value: b"value",
        });
        kernel.execute(&Command::Expire {
            key: b"{scan}existing",
            seconds: 60,
        });
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"{scan}queued",
                value: b"later",
            }),
            Response::Queued
        );

        let scan = kernel.execute(&Command::Scan {
            cursor: 0,
            count: 10,
        });
        assert_eq!(
            scan,
            Response::Array(vec![
                Response::Value(Some(b"0".to_vec())),
                Response::Array(vec![Response::Value(Some(b"{scan}existing".to_vec()))]),
            ])
        );
        assert!(!is_write(&Command::Scan {
            cursor: 0,
            count: 10,
        }));
        assert_eq!(
            kernel.execute(&Command::Get {
                key: b"{scan}existing"
            }),
            Response::Queued
        );
        assert_eq!(
            kernel.execute(&Command::Exec),
            Response::Array(vec![
                Response::Empty,
                Response::Value(Some(b"value".to_vec()))
            ])
        );
        assert_eq!(
            kernel.execute(&Command::Ttl {
                key: b"{scan}existing"
            }),
            Response::Integer(60)
        );
    }

    #[test]
    fn set_overwrites_previous_value() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        let overwritten = kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE2,
        });
        assert_eq!(overwritten, Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE2.to_vec()))
        );
    }

    #[test]
    fn delete_hit_then_get_absent() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(
            kernel.execute(&Command::Delete { key: KEY }),
            Response::Deleted(true)
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(None)
        );
    }

    #[test]
    fn delete_miss_returns_false() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            kernel.execute(&Command::Delete { key: KEY }),
            Response::Deleted(false)
        );
    }

    #[test]
    fn expire_existing_and_missing() {
        let (mut kernel, _clock) = kernel_with_fake_clock();
        assert_eq!(
            kernel.execute(&Command::Expire {
                key: KEY,
                seconds: 10
            }),
            Response::Integer(0)
        );
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(
            kernel.execute(&Command::Expire {
                key: KEY,
                seconds: 10
            }),
            Response::Integer(1)
        );
    }

    #[test]
    fn ttl_codes_and_remaining_seconds() {
        let (mut kernel, _clock) = kernel_with_fake_clock();
        assert_eq!(
            kernel.execute(&Command::Ttl { key: KEY }),
            Response::Integer(-2)
        );

        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(
            kernel.execute(&Command::Ttl { key: KEY }),
            Response::Integer(-1)
        );

        kernel.execute(&Command::Expire {
            key: KEY,
            seconds: 5,
        });
        let ttl = kernel.execute(&Command::Ttl { key: KEY });
        match ttl {
            Response::Integer(n) => assert!((0..=5).contains(&n)),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn get_after_deadline_is_none() {
        let (mut kernel, clock) = kernel_with_fake_clock();
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        kernel.execute(&Command::Expire {
            key: KEY,
            seconds: 1,
        });
        clock.advance(Duration::from_secs(2));
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(None)
        );
        assert_eq!(
            kernel.execute(&Command::Ttl { key: KEY }),
            Response::Integer(-2)
        );
    }

    #[test]
    fn expire_zero_seconds_expires_immediately_on_access() {
        let (mut kernel, _clock) = kernel_with_fake_clock();
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(
            kernel.execute(&Command::Expire {
                key: KEY,
                seconds: 0
            }),
            Response::Integer(1)
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(None)
        );
    }

    #[test]
    fn save_disabled_returns_error() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(
            kernel.execute(&Command::Save),
            Response::Error(ERR_SAVE_DISABLED.to_string())
        );
    }

    #[test]
    fn save_to_tempfile_ok_and_decodable() {
        let path = temp_dbfile("ok.snap");
        let store = FileSnapshotStore::new(&path);
        let mut kernel = Kernel::with_store(MemoryStorageEngine::new(), Box::new(store.clone()));
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(kernel.execute(&Command::Save), Response::Empty);

        let bytes = store.load().unwrap().expect("file written");
        assert!(!bytes.is_empty());
        let entries = decode(&bytes).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key, KEY);
        assert_eq!(entries[0].value, VALUE);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn save_impossible_path_returns_error() {
        let path = PathBuf::from("/no/such/dir/janus-f302-save.snap");
        let mut kernel = Kernel::with_store(
            MemoryStorageEngine::new(),
            Box::new(FileSnapshotStore::new(path)),
        );
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(
            kernel.execute(&Command::Save),
            Response::Error(ERR_SAVE_FAILED.to_string())
        );
    }

    #[test]
    fn set_save_load_into_new_engine_get_hit() {
        let path = temp_dbfile("roundtrip.snap");
        let store = FileSnapshotStore::new(&path);
        let mut kernel = Kernel::with_store(MemoryStorageEngine::new(), Box::new(store.clone()));
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(kernel.execute(&Command::Save), Response::Empty);

        let mut engine = MemoryStorageEngine::new();
        boot_load(&mut engine, &store).unwrap();
        let mut restored = Kernel::new(engine);
        assert_eq!(
            restored.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE.to_vec()))
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn boot_without_file_leaves_engine_empty() {
        let path = temp_dbfile("missing.snap");
        let _ = std::fs::remove_file(&path);
        let store = FileSnapshotStore::new(&path);
        let mut engine = MemoryStorageEngine::new();
        boot_load(&mut engine, &store).unwrap();
        assert_eq!(engine.get(KEY), None);
    }

    #[test]
    fn set_expire_with_wal_grows_file_and_replay_get_ttl() {
        let path = temp_wal("set-expire");
        let writer = WalWriter::create(&path).unwrap();
        let header_len = std::fs::metadata(&path).unwrap().len();
        let mut kernel = Kernel::with_wal(MemoryStorageEngine::new(), writer);
        assert_eq!(
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Expire {
                key: KEY,
                seconds: 60
            }),
            Response::Integer(1)
        );
        drop(kernel);
        assert!(std::fs::metadata(&path).unwrap().len() > header_len);

        let mut engine = MemoryStorageEngine::new();
        replay_wal(&path, &mut engine).unwrap();
        assert_eq!(engine.get(KEY), Some(VALUE));
        match engine.ttl(KEY) {
            Ttl::Remaining(d) => assert!((1..=60).contains(&d.as_secs())),
            other => panic!("unexpected ttl {other:?}"),
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn delete_with_wal_replay_miss() {
        let path = temp_wal("delete");
        let writer = WalWriter::create(&path).unwrap();
        let mut kernel = Kernel::with_wal(MemoryStorageEngine::new(), writer);
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(
            kernel.execute(&Command::Delete { key: KEY }),
            Response::Deleted(true)
        );
        drop(kernel);

        let mut engine = MemoryStorageEngine::new();
        replay_wal(&path, &mut engine).unwrap();
        assert_eq!(engine.get(KEY), None);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn boot_wal_missing_file_leaves_engine_empty() {
        let path = temp_wal("boot-missing");
        assert!(!path.exists());
        let mut engine = MemoryStorageEngine::new();
        let _writer = boot_wal(&path, &mut engine).unwrap();
        assert_eq!(engine.get(KEY), None);
        assert!(path.exists());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn without_wal_set_does_not_create_wal_file() {
        let path = temp_wal("no-wal");
        assert!(!path.exists());
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        kernel.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert!(!path.exists());
    }

    #[test]
    fn expire_miss_does_not_append_wal() {
        let path = temp_wal("expire-miss");
        let writer = WalWriter::create(&path).unwrap();
        let header_len = std::fs::metadata(&path).unwrap().len();
        let mut kernel = Kernel::with_wal(MemoryStorageEngine::new(), writer);
        assert_eq!(
            kernel.execute(&Command::Expire {
                key: KEY,
                seconds: 10
            }),
            Response::Integer(0)
        );
        drop(kernel);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), header_len);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn delete_miss_does_not_append_wal() {
        let path = temp_wal("delete-miss");
        let writer = WalWriter::create(&path).unwrap();
        let header_len = std::fs::metadata(&path).unwrap().len();
        let mut kernel = Kernel::with_wal(MemoryStorageEngine::new(), writer);
        assert_eq!(
            kernel.execute(&Command::Delete { key: KEY }),
            Response::Deleted(false)
        );
        drop(kernel);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), header_len);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn boot_wal_replays_existing_file() {
        let path = temp_wal("boot-replay");
        {
            let writer = WalWriter::create(&path).unwrap();
            let mut kernel = Kernel::with_wal(MemoryStorageEngine::new(), writer);
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            });
        }
        let mut engine = MemoryStorageEngine::new();
        let _writer = boot_wal(&path, &mut engine).unwrap();
        assert_eq!(engine.get(KEY), Some(VALUE));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn shared_arc_mutex_two_threads_set_get() {
        let kernel = Arc::new(Mutex::new(Kernel::new(MemoryStorageEngine::new())));
        let barrier = Arc::new(Barrier::new(2));

        let setter_kernel = Arc::clone(&kernel);
        let setter_barrier = Arc::clone(&barrier);
        let setter = thread::spawn(move || {
            {
                let mut g = lock_kernel(&setter_kernel);
                assert_eq!(
                    g.execute(&Command::Set {
                        key: KEY,
                        value: VALUE,
                    }),
                    Response::Empty
                );
            }
            setter_barrier.wait();
        });

        let getter_kernel = Arc::clone(&kernel);
        let getter_barrier = Arc::clone(&barrier);
        let getter = thread::spawn(move || {
            getter_barrier.wait();
            let mut g = lock_kernel(&getter_kernel);
            assert_eq!(
                g.execute(&Command::Get { key: KEY }),
                Response::Value(Some(VALUE.to_vec()))
            );
        });

        setter.join().expect("setter");
        getter.join().expect("getter");
    }

    #[test]
    fn shared_arc_mutex_interleaved_delete_get_miss() {
        let kernel = Arc::new(Mutex::new(Kernel::new(MemoryStorageEngine::new())));
        let after_set = Arc::new(Barrier::new(2));
        let after_delete = Arc::new(Barrier::new(2));

        let writer_kernel = Arc::clone(&kernel);
        let writer_after_set = Arc::clone(&after_set);
        let writer_after_delete = Arc::clone(&after_delete);
        let writer = thread::spawn(move || {
            {
                let mut g = lock_kernel(&writer_kernel);
                g.execute(&Command::Set {
                    key: KEY,
                    value: VALUE,
                });
            }
            writer_after_set.wait();
            writer_after_delete.wait();
            let mut g = lock_kernel(&writer_kernel);
            assert_eq!(g.execute(&Command::Get { key: KEY }), Response::Value(None));
        });

        let deleter_kernel = Arc::clone(&kernel);
        let deleter_after_set = Arc::clone(&after_set);
        let deleter_after_delete = Arc::clone(&after_delete);
        let deleter = thread::spawn(move || {
            deleter_after_set.wait();
            {
                let mut g = lock_kernel(&deleter_kernel);
                assert_eq!(
                    g.execute(&Command::Delete { key: KEY }),
                    Response::Deleted(true)
                );
            }
            deleter_after_delete.wait();
        });

        writer.join().expect("writer");
        deleter.join().expect("deleter");
    }

    #[test]
    fn shared_arc_mutex_last_write_wins() {
        let kernel = Arc::new(Mutex::new(Kernel::new(MemoryStorageEngine::new())));
        let mut handles = Vec::new();
        for id in 0u8..4 {
            let k = Arc::clone(&kernel);
            handles.push(thread::spawn(move || {
                let value = [id];
                for _ in 0..40 {
                    let mut g = lock_kernel(&k);
                    g.execute(&Command::Set {
                        key: KEY,
                        value: &value,
                    });
                }
            }));
        }
        for h in handles {
            h.join().expect("worker");
        }
        let mut g = lock_kernel(&kernel);
        match g.execute(&Command::Get { key: KEY }) {
            Response::Value(Some(v)) => {
                assert_eq!(v.len(), 1);
                assert!((0u8..4).contains(&v[0]), "unexpected last write {v:?}");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    /// Channel sink: primary replicates into a Vec the replica can drain.
    struct ChannelSink {
        records: Arc<Mutex<Vec<ReplicationRecord>>>,
    }

    impl ReplicationSink for ChannelSink {
        fn replicate(&mut self, record: &ReplicationRecord) -> Result<(), ()> {
            self.records.lock().unwrap().push(record.clone());
            Ok(())
        }
    }

    /// Sink that always fails (tests ERR replication failed).
    struct FailingSink;

    impl ReplicationSink for FailingSink {
        fn replicate(&mut self, _record: &ReplicationRecord) -> Result<(), ()> {
            Err(())
        }
    }

    #[test]
    fn primary_sink_apply_replica_get_hit() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let mut primary = Kernel::with_replica(
            MemoryStorageEngine::new(),
            Box::new(ChannelSink {
                records: Arc::clone(&records),
            }),
        );
        assert_eq!(
            primary.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Empty
        );
        assert_eq!(
            primary.execute(&Command::Expire {
                key: KEY,
                seconds: 30
            }),
            Response::Integer(1)
        );

        let mut replica = Kernel::new(MemoryStorageEngine::new());
        for record in records.lock().unwrap().drain(..) {
            apply_replication_record(&mut replica, &record);
        }
        assert_eq!(
            replica.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE.to_vec()))
        );
        match replica.execute(&Command::Ttl { key: KEY }) {
            Response::Integer(n) => assert!((1..=30).contains(&n)),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn primary_delete_replicates_and_replica_miss() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let mut primary = Kernel::with_replica(
            MemoryStorageEngine::new(),
            Box::new(ChannelSink {
                records: Arc::clone(&records),
            }),
        );
        primary.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        assert_eq!(
            primary.execute(&Command::Delete { key: KEY }),
            Response::Deleted(true)
        );

        let mut replica = Kernel::new(MemoryStorageEngine::new());
        for record in records.lock().unwrap().drain(..) {
            apply_replication_record(&mut replica, &record);
        }
        assert_eq!(
            replica.execute(&Command::Get { key: KEY }),
            Response::Value(None)
        );
    }

    #[test]
    fn get_ttl_save_do_not_replicate() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let mut primary = Kernel::with_replica(
            MemoryStorageEngine::new(),
            Box::new(ChannelSink {
                records: Arc::clone(&records),
            }),
        );
        primary.execute(&Command::Set {
            key: KEY,
            value: VALUE,
        });
        records.lock().unwrap().clear();

        let _ = primary.execute(&Command::Get { key: KEY });
        let _ = primary.execute(&Command::Ttl { key: KEY });
        let _ = primary.execute(&Command::Save);
        assert!(records.lock().unwrap().is_empty());
    }

    #[test]
    fn delete_miss_and_expire_miss_do_not_replicate() {
        let records = Arc::new(Mutex::new(Vec::new()));
        let mut primary = Kernel::with_replica(
            MemoryStorageEngine::new(),
            Box::new(ChannelSink {
                records: Arc::clone(&records),
            }),
        );
        assert_eq!(
            primary.execute(&Command::Delete { key: KEY }),
            Response::Deleted(false)
        );
        assert_eq!(
            primary.execute(&Command::Expire {
                key: KEY,
                seconds: 10
            }),
            Response::Integer(0)
        );
        assert!(records.lock().unwrap().is_empty());
    }

    #[test]
    fn sink_failure_returns_error_without_rollback() {
        let mut primary = Kernel::with_replica(MemoryStorageEngine::new(), Box::new(FailingSink));
        assert_eq!(
            primary.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Error(ERR_REPLICATION_FAILED.to_string())
        );
        // Local mutation kept (same trade-off as WAL append fail).
        assert_eq!(
            primary.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE.to_vec()))
        );
    }

    #[test]
    fn apply_replication_record_set_delete_expire() {
        let mut replica = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            apply_replication_record(
                &mut replica,
                &ReplicationRecord::Set {
                    key: KEY.to_vec(),
                    value: VALUE.to_vec(),
                }
            ),
            Response::Empty
        );
        assert_eq!(
            apply_replication_record(
                &mut replica,
                &ReplicationRecord::Expire {
                    key: KEY.to_vec(),
                    seconds: 5,
                }
            ),
            Response::Integer(1)
        );
        assert_eq!(
            apply_replication_record(
                &mut replica,
                &ReplicationRecord::Delete { key: KEY.to_vec() }
            ),
            Response::Deleted(true)
        );
        assert_eq!(
            replica.execute(&Command::Get { key: KEY }),
            Response::Value(None)
        );
    }

    #[test]
    fn bootstrap_snapshot_round_trip_and_invalid_refused() {
        let mut primary = Kernel::with_replica(
            MemoryStorageEngine::new(),
            Box::new(FakeReplicationSink::new()),
        );
        assert_eq!(
            primary.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Empty
        );
        let bytes = primary.export_replication_snapshot();
        primary.bootstrap_replica().expect("send_snapshot no-op ok");

        let mut replica = Kernel::new(MemoryStorageEngine::new());
        apply_bootstrap_snapshot(&mut replica, &bytes).expect("import");
        assert_eq!(
            replica.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE.to_vec()))
        );

        // Truncated blob must not clear existing replica state.
        assert!(apply_bootstrap_snapshot(&mut replica, b"JANUS").is_err());
        assert_eq!(
            replica.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE.to_vec()))
        );
    }

    #[test]
    fn multi_set_set_exec_get_hits() {
        // Same-slot keys via hash tags (cross-slot MULTI is rejected separately).
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"{t}a",
                value: b"1",
            }),
            Response::Queued
        );
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"{t}b",
                value: b"2",
            }),
            Response::Queued
        );
        assert_eq!(
            kernel.execute(&Command::Exec),
            Response::Array(vec![Response::Empty, Response::Empty])
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"{t}a" }),
            Response::Value(Some(b"1".to_vec()))
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"{t}b" }),
            Response::Value(Some(b"2".to_vec()))
        );
    }

    #[test]
    fn discard_does_not_apply_queued_sets() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Queued
        );
        assert_eq!(kernel.execute(&Command::Discard), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(None)
        );
    }

    #[test]
    fn nested_multi_and_exec_without_multi_are_errors() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            kernel.execute(&Command::Exec),
            Response::Error(ERR_EXEC_WITHOUT_MULTI.to_string())
        );
        assert_eq!(
            kernel.execute(&Command::Discard),
            Response::Error(ERR_DISCARD_WITHOUT_MULTI.to_string())
        );
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Multi),
            Response::Error(ERR_MULTI_NESTED.to_string())
        );
    }

    #[test]
    fn empty_exec_returns_empty_array() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(kernel.execute(&Command::Exec), Response::Array(vec![]));
    }

    #[test]
    fn info_reports_set_get_hit_and_miss_counters() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE.to_vec()))
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"missing" }),
            Response::Value(None)
        );

        let info = kernel.execute(&Command::Info);
        let Response::Value(Some(payload)) = info else {
            panic!("expected Value payload, got {info:?}");
        };
        let text = String::from_utf8(payload).expect("utf8");
        // SET + GET hit + GET miss + Info = 4
        assert!(
            text.contains("total_commands:4"),
            "unexpected total in {text}"
        );
        assert!(
            text.contains("keyspace_hits:1"),
            "unexpected hits in {text}"
        );
        assert!(
            text.contains("keyspace_misses:1"),
            "unexpected misses in {text}"
        );
        assert!(text.starts_with("# Stats\n"), "missing section header");
    }

    #[test]
    fn multi_queued_commands_count_only_on_exec_apply() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty); // +1
        assert_eq!(
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Queued
        ); // no total bump
        assert_eq!(
            kernel.execute(&Command::Exec),
            Response::Array(vec![Response::Empty])
        ); // +1 Exec +1 applied Set

        let info = kernel.execute(&Command::Info); // +1
        let Response::Value(Some(payload)) = info else {
            panic!("expected Value payload, got {info:?}");
        };
        let text = String::from_utf8(payload).expect("utf8");
        // Multi + Exec + applied Set + Info = 4
        assert!(
            text.contains("total_commands:4"),
            "unexpected total in {text}"
        );
    }

    #[test]
    fn traces_reports_set_get_spans_in_order() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: KEY }),
            Response::Value(Some(VALUE.to_vec()))
        );

        let traces = kernel.execute(&Command::Traces);
        let Response::Value(Some(payload)) = traces else {
            panic!("expected Value payload, got {traces:?}");
        };
        let text = String::from_utf8(payload).expect("utf8");
        assert!(
            text.starts_with("# Traces\n"),
            "missing section header in {text}"
        );
        assert!(text.contains("1 SET\n"), "missing SET span in {text}");
        assert!(text.contains("2 GET\n"), "missing GET span in {text}");
        assert!(text.contains("3 TRACES\n"), "missing TRACES span in {text}");
    }

    #[test]
    fn multi_queued_commands_span_only_on_exec_apply() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Queued
        ); // no SET span while queued
        assert_eq!(
            kernel.execute(&Command::Exec),
            Response::Array(vec![Response::Empty])
        );

        let traces = kernel.execute(&Command::Traces);
        let Response::Value(Some(payload)) = traces else {
            panic!("expected Value payload, got {traces:?}");
        };
        let text = String::from_utf8(payload).expect("utf8");
        // MULTI, EXEC, applied SET, TRACES — no extra SET between MULTI and EXEC
        assert_eq!(
            text, "# Traces\n1 MULTI\n2 EXEC\n3 SET\n4 TRACES\n",
            "unexpected spans in {text}"
        );
    }

    #[test]
    fn traces_ring_buffer_drops_oldest_on_overflow() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        for i in 0..(TRACE_CAPACITY + 1) {
            let key = format!("k{i}");
            kernel.execute(&Command::Set {
                key: key.as_bytes(),
                value: VALUE,
            });
        }
        // After 65 SETs the buffer holds ids 2..=65. TRACES (id 66) drops id 2.
        let traces = kernel.execute(&Command::Traces);
        let Response::Value(Some(payload)) = traces else {
            panic!("expected Value payload, got {traces:?}");
        };
        let text = String::from_utf8(payload).expect("utf8");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "# Traces");
        assert!(
            !lines.iter().any(|l| *l == "1 SET"),
            "oldest dropped: {text}"
        );
        assert!(
            !lines.iter().any(|l| *l == "2 SET"),
            "id 2 dropped by TRACES: {text}"
        );
        assert!(lines.iter().any(|l| *l == "3 SET"), "expected id 3: {text}");
        assert!(
            lines
                .iter()
                .any(|l| *l == format!("{} SET", TRACE_CAPACITY + 1)),
            "expected newest SET: {text}"
        );
        assert!(
            lines
                .iter()
                .any(|l| *l == format!("{} TRACES", TRACE_CAPACITY + 2)),
            "expected TRACES: {text}"
        );
        let span_lines = lines.iter().skip(1).filter(|l| !l.is_empty()).count();
        assert_eq!(span_lines, TRACE_CAPACITY);
    }

    const PASSWORD: &[u8] = b"s3cret";

    #[test]
    fn default_kernel_does_not_require_auth() {
        let kernel = Kernel::new(MemoryStorageEngine::new());
        assert!(!kernel.auth_required());
    }

    #[test]
    fn with_requirepass_requires_auth() {
        let kernel = Kernel::new(MemoryStorageEngine::new()).with_requirepass(PASSWORD);
        assert!(kernel.auth_required());
    }

    #[test]
    fn auth_matching_password_returns_empty() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new()).with_requirepass(PASSWORD);
        assert_eq!(
            kernel.execute(&Command::Auth { password: PASSWORD }),
            Response::Empty
        );
    }

    #[test]
    fn auth_wrong_password_returns_stable_error() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new()).with_requirepass(PASSWORD);
        assert_eq!(
            kernel.execute(&Command::Auth { password: b"wrong" }),
            Response::Error(ERR_AUTH_INVALID_PASSWORD.to_string())
        );
        assert_eq!(
            kernel.execute(&Command::Auth { password: b"" }),
            Response::Error(ERR_AUTH_INVALID_PASSWORD.to_string())
        );
    }

    #[test]
    fn auth_without_requirepass_returns_stable_error() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            kernel.execute(&Command::Auth { password: PASSWORD }),
            Response::Error(ERR_AUTH_NOT_CONFIGURED.to_string())
        );
    }

    #[test]
    fn auth_inside_multi_is_rejected_and_transaction_stays_open() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new()).with_requirepass(PASSWORD);
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Auth { password: PASSWORD }),
            Response::Error(ERR_AUTH_IN_MULTI.to_string())
        );
        assert_eq!(
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Queued
        );
        assert_eq!(
            kernel.execute(&Command::Exec),
            Response::Array(vec![Response::Empty])
        );
    }

    const READONLY_PASSWORD: &[u8] = b"r3ader";

    fn kernel_with_roles() -> Kernel {
        Kernel::new(MemoryStorageEngine::new())
            .with_requirepass(PASSWORD)
            .with_readonly_pass(READONLY_PASSWORD)
    }

    #[test]
    fn role_for_maps_each_password_to_its_role() {
        let kernel = kernel_with_roles();
        assert_eq!(kernel.role_for(PASSWORD), Some(Role::Full));
        assert_eq!(kernel.role_for(READONLY_PASSWORD), Some(Role::ReadOnly));
        assert_eq!(kernel.role_for(b"wrong"), None);
        assert_eq!(kernel.role_for(b""), None);
    }

    #[test]
    fn role_for_without_passwords_is_none() {
        let kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.role_for(PASSWORD), None);
        assert!(!kernel.auth_required());
    }

    #[test]
    fn equal_passwords_resolve_to_full() {
        let kernel = Kernel::new(MemoryStorageEngine::new())
            .with_requirepass(PASSWORD)
            .with_readonly_pass(PASSWORD);
        assert_eq!(kernel.role_for(PASSWORD), Some(Role::Full));
    }

    #[test]
    fn readonly_pass_alone_requires_auth_and_grants_readonly() {
        let mut kernel =
            Kernel::new(MemoryStorageEngine::new()).with_readonly_pass(READONLY_PASSWORD);
        assert!(kernel.auth_required());
        assert_eq!(kernel.role_for(READONLY_PASSWORD), Some(Role::ReadOnly));
        assert_eq!(
            kernel.execute(&Command::Auth {
                password: READONLY_PASSWORD
            }),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Auth { password: PASSWORD }),
            Response::Error(ERR_AUTH_INVALID_PASSWORD.to_string())
        );
    }

    #[test]
    fn auth_accepts_both_passwords_and_rejects_others() {
        let mut kernel = kernel_with_roles();
        assert_eq!(
            kernel.execute(&Command::Auth { password: PASSWORD }),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Auth {
                password: READONLY_PASSWORD
            }),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Auth { password: b"wrong" }),
            Response::Error(ERR_AUTH_INVALID_PASSWORD.to_string())
        );
    }

    #[test]
    fn replica_write_gate_rejects_client_writes_until_promoted() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new()).with_accepts_writes(false);
        assert!(!kernel.accepts_writes());
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"k",
                value: b"v",
            }),
            Response::Error(ERR_READONLY_REPLICA.to_string())
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"k" }),
            Response::Value(None)
        );
        // Wire apply still mutates storage.
        assert_eq!(
            apply_replication_record(
                &mut kernel,
                &ReplicationRecord::Set {
                    key: b"k".to_vec(),
                    value: b"from-wire".to_vec(),
                }
            ),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"k" }),
            Response::Value(Some(b"from-wire".to_vec()))
        );
        kernel.set_accepts_writes(true);
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"k",
                value: b"promoted",
            }),
            Response::Empty
        );
    }

    #[test]
    fn is_write_classifies_every_command() {
        let writes = [
            Command::Set {
                key: KEY,
                value: VALUE,
            },
            Command::Delete { key: KEY },
            Command::Expire {
                key: KEY,
                seconds: 1,
            },
            Command::Save,
        ];
        let non_writes = [
            Command::Get { key: KEY },
            Command::Ttl { key: KEY },
            Command::Info,
            Command::Traces,
            Command::Multi,
            Command::Exec,
            Command::Discard,
            Command::Auth { password: PASSWORD },
            Command::ClusterSlots,
            Command::Asking,
            Command::Wait {
                numreplicas: 1,
                timeout_ms: 0,
            },
        ];
        for command in &writes {
            assert!(is_write(command), "{command:?} should be a write");
        }
        for command in &non_writes {
            assert!(!is_write(command), "{command:?} should not be a write");
        }
    }

    #[test]
    fn wait_inside_multi_is_rejected() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Wait {
                numreplicas: 1,
                timeout_ms: 100,
            }),
            Response::Error(ERR_WAIT_IN_MULTI.to_string())
        );
        assert!(kernel.in_multi());
        assert_eq!(
            kernel.execute(&Command::Set {
                key: KEY,
                value: VALUE,
            }),
            Response::Queued
        );
    }

    #[test]
    fn wait_without_progress_returns_zero() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(
            kernel.execute(&Command::Wait {
                numreplicas: 1,
                timeout_ms: 50,
            }),
            Response::Integer(0)
        );
    }

    #[test]
    fn full_ownership_preserves_single_key_behavior() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert!(kernel.owned_slots().is_full());
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"foo",
                value: b"1",
            }),
            Response::Empty
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"foo" }),
            Response::Value(Some(b"1".to_vec()))
        );
        assert_eq!(
            kernel.execute(&Command::Delete { key: b"foo" }),
            Response::Deleted(true)
        );
    }

    #[test]
    fn partial_ownership_rejects_unowned_key_without_host_port() {
        let foo_slot = crate::slot::slot(b"foo");
        let mut kernel = Kernel::new(MemoryStorageEngine::new())
            .with_owned_slots(SlotOwnership::from_slots([foo_slot]));
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"foo",
                value: b"ok",
            }),
            Response::Empty
        );
        let err = kernel.execute(&Command::Get { key: b"bar" });
        assert_eq!(err, Response::Error(ERR_SLOT_NOT_OWNED.to_string()));
        if let Response::Error(msg) = err {
            assert!(!msg.contains(':'));
            assert!(!msg.contains("MOVED"));
        }
    }

    #[test]
    fn multi_cross_slot_fails_with_stable_domain_error() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"foo",
                value: b"1",
            }),
            Response::Queued
        );
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"bar",
                value: b"2",
            }),
            Response::Queued
        );
        assert_eq!(
            kernel.execute(&Command::Exec),
            Response::Error(ERR_CROSSSLOT.to_string())
        );
        // Transaction aborted: neither key was applied.
        assert_eq!(
            kernel.execute(&Command::Get { key: b"foo" }),
            Response::Value(None)
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"bar" }),
            Response::Value(None)
        );
    }

    #[test]
    fn multi_same_slot_hash_tags_succeed() {
        let mut kernel = Kernel::new(MemoryStorageEngine::new());
        assert_eq!(kernel.execute(&Command::Multi), Response::Empty);
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"{user}a",
                value: b"1",
            }),
            Response::Queued
        );
        assert_eq!(
            kernel.execute(&Command::Set {
                key: b"{user}b",
                value: b"2",
            }),
            Response::Queued
        );
        assert_eq!(
            kernel.execute(&Command::Exec),
            Response::Array(vec![Response::Empty, Response::Empty])
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"{user}a" }),
            Response::Value(Some(b"1".to_vec()))
        );
        assert_eq!(
            kernel.execute(&Command::Get { key: b"{user}b" }),
            Response::Value(Some(b"2".to_vec()))
        );
    }

    #[test]
    fn migrating_absent_key_signals_domain_ask_without_host_port() {
        let foo_slot = crate::slot::slot(b"foo");
        let mut source = Kernel::new(MemoryStorageEngine::new())
            .with_owned_slots(SlotOwnership::from_slots([foo_slot]));
        source.begin_migrating(foo_slot);
        assert!(source.is_migrating(foo_slot));
        let err = source.execute(&Command::Get { key: b"foo" });
        assert_eq!(err, Response::Error(ERR_SLOT_MIGRATING.to_string()));
        if let Response::Error(msg) = err {
            assert!(!msg.contains(':'));
            assert!(!msg.contains("ASK "));
            assert!(!msg.contains("MOVED"));
        }
        assert_eq!(
            source.execute(&Command::Set {
                key: b"foo",
                value: b"here",
            }),
            Response::Error(ERR_SLOT_MIGRATING.to_string())
        );
    }

    #[test]
    fn migrating_present_key_serves_locally() {
        let foo_slot = crate::slot::slot(b"foo");
        let mut source = Kernel::new(MemoryStorageEngine::new())
            .with_owned_slots(SlotOwnership::from_slots([foo_slot]));
        assert_eq!(
            source.execute(&Command::Set {
                key: b"foo",
                value: b"v",
            }),
            Response::Empty
        );
        source.begin_migrating(foo_slot);
        assert_eq!(
            source.execute(&Command::Get { key: b"foo" }),
            Response::Value(Some(b"v".to_vec()))
        );
    }

    #[test]
    fn importing_requires_asking_then_slot_transfer_completes() {
        let foo_slot = crate::slot::slot(b"foo");
        let mut source = Kernel::new(MemoryStorageEngine::new())
            .with_owned_slots(SlotOwnership::from_slots([foo_slot]));
        let mut dest =
            Kernel::new(MemoryStorageEngine::new()).with_owned_slots(SlotOwnership::from_slots([]));

        assert_eq!(
            source.execute(&Command::Set {
                key: b"foo",
                value: b"migrated",
            }),
            Response::Empty
        );
        source.begin_migrating(foo_slot);
        dest.begin_importing(foo_slot);

        assert_eq!(
            dest.execute(&Command::Get { key: b"foo" }),
            Response::Error(ERR_SLOT_NOT_OWNED.to_string())
        );

        let entries = source.export_slot(foo_slot);
        assert_eq!(entries.len(), 1);
        dest.import_slot_entries(&entries);
        assert_eq!(
            dest.execute_asking(&Command::Get { key: b"foo" }),
            Response::Value(Some(b"migrated".to_vec()))
        );

        source.finish_migrate_source(foo_slot);
        dest.finish_migrate_destination(foo_slot);
        assert!(!source.is_migrating(foo_slot));
        assert!(!dest.is_importing(foo_slot));
        assert!(!source.owned_slots().contains(foo_slot));
        assert!(dest.owned_slots().contains(foo_slot));
        assert_eq!(
            dest.execute(&Command::Get { key: b"foo" }),
            Response::Value(Some(b"migrated".to_vec()))
        );
        assert_eq!(
            source.execute(&Command::Get { key: b"foo" }),
            Response::Error(ERR_SLOT_NOT_OWNED.to_string())
        );
    }
}
