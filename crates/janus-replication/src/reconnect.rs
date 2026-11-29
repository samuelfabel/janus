//! Primary-side redial after replica-wire channel loss.
//!
//! **Who redials:** the primary (F18-01 model). The replica only accepts on
//! `--replica-bind`; it does not dial the primary. On EOF / write error the
//! primary reconnects with limited backoff, completes Hello / Sync, and either
//! PARTIAL-streams backlog records or signals FULL so the Kernel can bootstrap.

use std::{
    io,
    net::ToSocketAddrs,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    thread,
    time::Duration,
};

use janus_kernel::replication::{ReplicationRecord, ReplicationSink};

use crate::{
    backlog::{ReplicationBacklog, SyncDecision},
    sink::{ConnectedSink, TcpReplicationSink},
};

/// Limited reconnect backoff for primary → replica redial.
#[derive(Debug, Clone, Copy)]
pub struct ReconnectPolicy {
    /// Maximum redial attempts after a channel drop (including the first retry).
    pub max_attempts: u32,
    /// Initial sleep before the first retry.
    pub initial_backoff: Duration,
    /// Cap for exponential backoff.
    pub max_backoff: Duration,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 8,
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(500),
        }
    }
}

impl ReconnectPolicy {
    /// Policy tuned for fast e2e / harness reconnect.
    pub fn harness() -> Self {
        Self {
            max_attempts: 40,
            initial_backoff: Duration::from_millis(10),
            max_backoff: Duration::from_millis(100),
        }
    }
}

/// Connect with Hello / Sync, retrying on transport errors with backoff.
pub fn connect_with_retry(
    addr: impl ToSocketAddrs + Clone,
    backlog: Arc<Mutex<ReplicationBacklog>>,
    acked_offset: Arc<AtomicU64>,
    policy: ReconnectPolicy,
) -> io::Result<ConnectedSink> {
    let mut delay = policy.initial_backoff;
    let mut last_err: Option<io::Error> = None;
    for attempt in 0..=policy.max_attempts {
        if attempt > 0 {
            thread::sleep(delay);
            delay = (delay.saturating_mul(2)).min(policy.max_backoff);
        }
        match TcpReplicationSink::connect_with_backlog_and_ack(
            addr.clone(),
            Arc::clone(&backlog),
            Arc::clone(&acked_offset),
        ) {
            Ok(connected) => return Ok(connected),
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::new(io::ErrorKind::Other, "reconnect exhausted")))
}

/// Primary sink that redials `--replica-peer` after channel loss.
///
/// On PARTIAL reconnect the backlog delta is streamed during handshake and the
/// failed write is treated as delivered (already appended before the drop).
/// On FULL reconnect [`needs_snapshot_bootstrap`](ReplicationSink::needs_snapshot_bootstrap)
/// is set so the Kernel can export + [`send_snapshot`](ReplicationSink::send_snapshot)
/// without inventing a second wire path.
pub struct ReconnectingTcpReplicationSink {
    peer: String,
    backlog: Arc<Mutex<ReplicationBacklog>>,
    acked_offset: Arc<AtomicU64>,
    policy: ReconnectPolicy,
    inner: Option<TcpReplicationSink>,
    needs_full_bootstrap: bool,
}

impl ReconnectingTcpReplicationSink {
    /// Wrap an already-connected sink (initial primary attach).
    pub fn from_connected(
        peer: impl Into<String>,
        connected: ConnectedSink,
        policy: ReconnectPolicy,
    ) -> Self {
        let sink = connected.sink;
        let backlog = sink.backlog();
        let acked_offset = sink.acked_offset_handle();
        // Initial FULL is completed by composition via `bootstrap_replica`, not
        // the mid-replicate Kernel snapshot hook (that is only for redial).
        Self {
            peer: peer.into(),
            backlog,
            acked_offset,
            policy,
            inner: Some(sink),
            needs_full_bootstrap: false,
        }
    }

    /// Connect with retry, then wrap.
    pub fn connect(
        peer: impl Into<String>,
        backlog: Arc<Mutex<ReplicationBacklog>>,
        policy: ReconnectPolicy,
    ) -> io::Result<(Self, SyncDecision)> {
        let peer = peer.into();
        let acked = Arc::new(AtomicU64::new(0));
        let connected = connect_with_retry(
            peer.as_str(),
            Arc::clone(&backlog),
            Arc::clone(&acked),
            policy,
        )?;
        let decision = connected.decision;
        Ok((Self::from_connected(peer, connected, policy), decision))
    }

    /// Shared backlog.
    pub fn backlog(&self) -> Arc<Mutex<ReplicationBacklog>> {
        Arc::clone(&self.backlog)
    }

    /// Stable Ack handle for [`crate::PeerProgressRegistry`] across redials.
    pub fn acked_offset_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.acked_offset)
    }

    /// Highest offset the peer has Ack'd.
    pub fn acked_offset(&self) -> u64 {
        self.acked_offset.load(Ordering::SeqCst)
    }

    /// Drop the live TCP session so the next `replicate` redials (harness / e2e).
    pub fn poison_channel(&mut self) {
        self.inner = None;
        self.needs_full_bootstrap = false;
    }

    fn redial(&mut self) -> Result<SyncDecision, ()> {
        self.inner = None;
        self.needs_full_bootstrap = false;
        let connected = connect_with_retry(
            self.peer.as_str(),
            Arc::clone(&self.backlog),
            Arc::clone(&self.acked_offset),
            self.policy,
        )
        .map_err(|_| ())?;
        let decision = connected.decision;
        self.needs_full_bootstrap = decision == SyncDecision::Full;
        self.inner = Some(connected.sink);
        Ok(decision)
    }
}

impl ReplicationSink for ReconnectingTcpReplicationSink {
    fn replicate(&mut self, record: &ReplicationRecord) -> Result<(), ()> {
        self.needs_full_bootstrap = false;

        if self.inner.is_none() {
            // Append before redial so Sync tip / PARTIAL delta include this write.
            {
                let mut guard = self.backlog.lock().map_err(|_| ())?;
                guard.push(record.clone());
            }
            return match self.redial()? {
                SyncDecision::Partial => Ok(()),
                SyncDecision::Full => Err(()),
            };
        }

        let inner = self.inner.as_mut().ok_or(())?;
        match inner.replicate(record) {
            Ok(()) => Ok(()),
            Err(()) => {
                // Record was already pushed by the inner sink before the write failed.
                match self.redial()? {
                    SyncDecision::Partial => {
                        // Handshake streamed backlog delta (includes this record).
                        Ok(())
                    }
                    SyncDecision::Full => Err(()),
                }
            }
        }
    }

    fn send_snapshot(&mut self, bytes: &[u8]) -> Result<(), ()> {
        if self.inner.is_none() {
            let _ = self.redial()?;
        }
        let inner = self.inner.as_mut().ok_or(())?;
        let result = inner.send_snapshot(bytes);
        if result.is_ok() {
            self.needs_full_bootstrap = false;
        }
        result
    }

    fn needs_snapshot_bootstrap(&self) -> bool {
        self.needs_full_bootstrap
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy_has_limited_attempts() {
        let p = ReconnectPolicy::default();
        assert!(p.max_attempts >= 1);
        assert!(p.initial_backoff <= p.max_backoff);
    }
}
