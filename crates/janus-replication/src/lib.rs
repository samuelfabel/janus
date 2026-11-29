//! Dedicated TCP replica wire for Janus.
//!
//! Frames [`janus_kernel::replication::ReplicationRecord`] values and domain
//! snapshot payloads between a primary [`TcpReplicationSink`] and a replica
//! [`accept_loop`]. The channel is separate from client RESP, Cap'n Proto RPC,
//! local SAVE files, and the WAL file format.
//!
//! **Stream identity:** `(replication_epoch, offset)`. The primary keeps a
//! limited [`ReplicationBacklog`] (default capacity
//! [`DEFAULT_BACKLOG_CAPACITY`] records). On connect the replica sends Hello;
//! the primary replies Sync PARTIAL (delta from backlog) or FULL (domain
//! snapshot via [`framing::Frame::Snapshot`]). This wire is **not** Redis
//! `PSYNC` / `REPLCONF`.
//!
//! **Reconnect:** the primary redials `--replica-peer` after channel loss
//! ([`ReconnectingTcpReplicationSink`]); the replica only accepts. Partial
//! sync is the default when the backlog still covers the peer offset.
//!
//! Single-shard HA helpers (`authority`, `health`, `supervisor`) detect a dead
//! primary, promote a replica (bumping epoch), and publish the new endpoint —
//! no Raft, gossip, or Sentinel protocol.

pub mod accept;
pub mod authority;
pub mod backlog;
pub mod framing;
pub mod health;
pub mod peer_progress;
pub mod progress;
pub mod reconnect;
pub mod sink;
pub mod supervisor;

pub use accept::{accept_loop, accept_loop_until};
pub use authority::ConfigAuthority;
pub use backlog::{
    ReplicationBacklog, SyncDecision, DEFAULT_BACKLOG_CAPACITY, INITIAL_EPOCH,
};
pub use framing::{
    decode_payload, encode, encode_frame, encode_snapshot, DecodeError, Frame, SyncMode,
};
pub use health::{probe_tcp, wait_until_dead, ProbeResult};
pub use peer_progress::PeerProgressRegistry;
pub use progress::ReplicaProgress;
pub use reconnect::{connect_with_retry, ReconnectPolicy, ReconnectingTcpReplicationSink};
pub use sink::{ConnectedSink, FailingTcpReplicationSink, TcpReplicationSink};
pub use supervisor::{
    detect_and_promote, promote_replica, promote_replica_with_stream, FailoverConfig,
};
