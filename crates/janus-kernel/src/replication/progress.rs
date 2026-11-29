//! Injected replication progress for client `WAIT` (no sockets in the Kernel).

use std::sync::Arc;

/// Read-only view of primary tip and peer ack offsets.
///
/// Composition injects an implementor (typically backed by the replication
/// backlog + per-peer Ack atomics). The Kernel never opens sockets here.
pub trait ReplicationProgress: Send + Sync {
    /// Highest offset assigned in the current epoch (`0` if none yet).
    fn tip_offset(&self) -> u64;

    /// How many replica peers currently report `acked_offset >= offset`.
    fn peers_at_least(&self, offset: u64) -> usize;
}

/// Poll peer acks until `numreplicas` are caught up or `timeout_ms` elapses.
///
/// `timeout_ms == 0` performs a single non-blocking check. The returned count
/// is capped at `numreplicas`. When `progress` is absent, returns `0`.
pub fn wait_for_replicas(
    progress: Option<&Arc<dyn ReplicationProgress>>,
    numreplicas: u64,
    timeout_ms: u64,
    target_offset: u64,
) -> i64 {
    let want = numreplicas as usize;
    if want == 0 {
        return 0;
    }
    let Some(progress) = progress else {
        return 0;
    };

    let count = |p: &Arc<dyn ReplicationProgress>| -> usize {
        p.peers_at_least(target_offset).min(want)
    };

    let first = count(progress);
    if first >= want || timeout_ms == 0 {
        return first as i64;
    }

    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    loop {
        let n = count(progress);
        if n >= want {
            return n as i64;
        }
        if std::time::Instant::now() >= deadline {
            return n as i64;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct FakeProgress {
        tip: AtomicU64,
        peers: Vec<AtomicU64>,
    }

    impl ReplicationProgress for FakeProgress {
        fn tip_offset(&self) -> u64 {
            self.tip.load(Ordering::SeqCst)
        }

        fn peers_at_least(&self, offset: u64) -> usize {
            self.peers
                .iter()
                .filter(|p| p.load(Ordering::SeqCst) >= offset)
                .count()
        }
    }

    #[test]
    fn wait_zero_timeout_is_non_blocking() {
        let progress: Arc<dyn ReplicationProgress> = Arc::new(FakeProgress {
            tip: AtomicU64::new(3),
            peers: vec![AtomicU64::new(0)],
        });
        assert_eq!(wait_for_replicas(Some(&progress), 1, 0, 3), 0);
    }

    #[test]
    fn wait_counts_caught_up_peer() {
        let progress: Arc<dyn ReplicationProgress> = Arc::new(FakeProgress {
            tip: AtomicU64::new(2),
            peers: vec![AtomicU64::new(2), AtomicU64::new(1)],
        });
        assert_eq!(wait_for_replicas(Some(&progress), 1, 0, 2), 1);
        assert_eq!(wait_for_replicas(Some(&progress), 2, 0, 2), 1);
        assert_eq!(wait_for_replicas(Some(&progress), 2, 0, 1), 2);
    }

    #[test]
    fn wait_without_progress_returns_zero() {
        assert_eq!(wait_for_replicas(None, 1, 100, 1), 0);
    }
}
