//! Primary-side aggregation of tip + peer Ack offsets for client `WAIT`.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};

use janus_kernel::ReplicationProgress;

use crate::backlog::ReplicationBacklog;

/// Shared tip (from backlog) and per-peer `acked_offset` handles.
#[derive(Debug, Default)]
pub struct PeerProgressRegistry {
    backlog: Arc<Mutex<ReplicationBacklog>>,
    peers: Mutex<Vec<Arc<AtomicU64>>>,
}

impl PeerProgressRegistry {
    /// Empty registry bound to `backlog` (tip source).
    pub fn new(backlog: Arc<Mutex<ReplicationBacklog>>) -> Self {
        Self {
            backlog,
            peers: Mutex::new(Vec::new()),
        }
    }

    /// Register a peer Ack counter (typically from [`crate::TcpReplicationSink`]).
    pub fn register_peer(&self, acked: Arc<AtomicU64>) {
        self.peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(acked);
    }

    /// Shared backlog this registry reads tip from.
    pub fn backlog(&self) -> Arc<Mutex<ReplicationBacklog>> {
        Arc::clone(&self.backlog)
    }
}

impl ReplicationProgress for PeerProgressRegistry {
    fn tip_offset(&self) -> u64 {
        self.backlog
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tip_offset()
    }

    fn peers_at_least(&self, offset: u64) -> usize {
        self.peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|acked| acked.load(Ordering::SeqCst) >= offset)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReplicationBacklog;

    #[test]
    fn registry_counts_peers_and_reads_tip() {
        let backlog = Arc::new(Mutex::new(ReplicationBacklog::new(8)));
        {
            let mut g = backlog.lock().unwrap();
            g.push(janus_kernel::replication::ReplicationRecord::Set {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            });
        }
        let registry = PeerProgressRegistry::new(Arc::clone(&backlog));
        let peer = Arc::new(AtomicU64::new(0));
        registry.register_peer(Arc::clone(&peer));
        assert_eq!(registry.tip_offset(), 1);
        assert_eq!(registry.peers_at_least(1), 0);
        peer.store(1, Ordering::SeqCst);
        assert_eq!(registry.peers_at_least(1), 1);
    }
}
