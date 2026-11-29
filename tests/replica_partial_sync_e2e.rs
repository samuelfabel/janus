//! TCP e2e: backlog offsets, partial reconnect, full-sync fallback, ack, epoch bump.

use std::{
    io::{Read, Write},
    net::TcpStream,
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use janus_kernel::replication::ReplicationSink;
use janus_replication::{
    promote_replica_with_stream, ReplicaProgress, ReplicationBacklog, SyncDecision,
    TcpReplicationSink, INITIAL_EPOCH,
};
use janus_types::{Command, Response};
use tokio::net::TcpListener;

fn resp_get(key: &str) -> Vec<u8> {
    format!("*2\r\n$3\r\nGET\r\n${}\r\n{key}\r\n", key.len()).into_bytes()
}

fn wait_until(mut predicate: impl FnMut() -> bool) {
    for _ in 0..200 {
        if predicate() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("condition not met in time");
}

fn replica_has(addr: &str, key: &str, bulk: &[u8]) -> bool {
    let mut replica = match TcpStream::connect(addr) {
        Ok(s) => s,
        Err(_) => return false,
    };
    if replica.write_all(&resp_get(key)).is_err() {
        return false;
    }
    let mut buf = vec![0u8; bulk.len()];
    matches!(replica.read_exact(&mut buf), Ok(())) && buf == bulk
}

#[tokio::test(flavor = "multi_thread")]
async fn reconnect_with_offset_in_backlog_is_partial_without_snapshot() {
    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let replica_wire_addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let replica_resp_addr = replica_resp.local_addr().expect("addr").to_string();

    let (handles, fut) =
        janus::serve_replica_ha(replica_resp, replica_wire, None, None).expect("ha");
    tokio::spawn(fut);
    thread::sleep(Duration::from_millis(50));

    let backlog = Arc::new(Mutex::new(ReplicationBacklog::new(64)));
    let connected = {
        let backlog = Arc::clone(&backlog);
        let peer = replica_wire_addr.clone();
        tokio::task::spawn_blocking(move || {
            TcpReplicationSink::connect_with_backlog(peer, backlog)
        })
        .await
        .expect("join")
        .expect("connect")
    };
    assert_eq!(connected.decision, SyncDecision::Full);
    let mut primary = janus::build_kernel(None, None)
        .expect("kernel")
        .with_replication(Box::new(connected.sink));
    primary.bootstrap_replica().expect("full sync");

    assert_eq!(
        primary.execute(&Command::Set {
            key: b"a",
            value: b"1",
        }),
        Response::Empty
    );
    assert_eq!(
        primary.execute(&Command::Set {
            key: b"b",
            value: b"2",
        }),
        Response::Empty
    );

    wait_until(|| {
        replica_has(&replica_resp_addr, "a", b"$1\r\n1\r\n")
            && replica_has(&replica_resp_addr, "b", b"$1\r\n2\r\n")
    });

    // Drop primary sink (disconnect). Replica progress should retain epoch/offset.
    drop(primary);
    thread::sleep(Duration::from_millis(80));
    assert_eq!(handles.progress.epoch(), INITIAL_EPOCH);
    assert!(handles.progress.last_applied() >= 2);

    // Seed more into the same backlog while disconnected (primary retains backlog).
    {
        let mut guard = backlog.lock().expect("lock");
        guard.push(janus_kernel::replication::ReplicationRecord::Set {
            key: b"c".to_vec(),
            value: b"3".to_vec(),
        });
    }

    let connected2 = {
        let backlog = Arc::clone(&backlog);
        let peer = replica_wire_addr.clone();
        tokio::task::spawn_blocking(move || {
            TcpReplicationSink::connect_with_backlog(peer, backlog)
        })
        .await
        .expect("join")
        .expect("reconnect")
    };
    assert_eq!(
        connected2.decision,
        SyncDecision::Partial,
        "offset still in backlog must partial-sync"
    );
    // PARTIAL must not call bootstrap_replica / import snapshot.
    let mut primary2 = janus::build_kernel(None, None)
        .expect("kernel2")
        .with_replication(Box::new(connected2.sink));
    assert_eq!(
        primary2.execute(&Command::Set {
            key: b"d",
            value: b"4",
        }),
        Response::Empty
    );

    wait_until(|| {
        replica_has(&replica_resp_addr, "c", b"$1\r\n3\r\n")
            && replica_has(&replica_resp_addr, "d", b"$1\r\n4\r\n")
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn backlog_eviction_forces_full_sync() {
    let backlog = Arc::new(Mutex::new(ReplicationBacklog::new(2)));
    {
        let mut guard = backlog.lock().expect("lock");
        guard.push(janus_kernel::replication::ReplicationRecord::Set {
            key: b"1".to_vec(),
            value: b"a".to_vec(),
        });
        guard.push(janus_kernel::replication::ReplicationRecord::Set {
            key: b"2".to_vec(),
            value: b"b".to_vec(),
        });
        guard.push(janus_kernel::replication::ReplicationRecord::Set {
            key: b"3".to_vec(),
            value: b"c".to_vec(),
        });
        // Offset 1 was evicted; a peer stuck at 0 cannot partial-sync.
        assert_eq!(guard.decide_sync(INITIAL_EPOCH, 0), SyncDecision::Full);
        assert_eq!(guard.decide_sync(INITIAL_EPOCH, 1), SyncDecision::Partial);
        assert_eq!(guard.decide_sync(INITIAL_EPOCH, 2), SyncDecision::Partial);
    }

    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let (_handles, fut) =
        janus::serve_replica_ha(replica_resp, replica_wire, None, None).expect("ha");
    tokio::spawn(fut);
    thread::sleep(Duration::from_millis(50));

    // Fresh replica Hello(0,0) → FULL even if backlog has data.
    let connected = {
        let backlog = Arc::clone(&backlog);
        tokio::task::spawn_blocking(move || TcpReplicationSink::connect_with_backlog(addr, backlog))
            .await
            .expect("join")
            .expect("connect")
    };
    assert_eq!(connected.decision, SyncDecision::Full);
}

#[tokio::test(flavor = "multi_thread")]
async fn epoch_mismatch_after_promote_forces_full_not_blind_partial() {
    let mut backlog = ReplicationBacklog::new(32);
    backlog.push(janus_kernel::replication::ReplicationRecord::Set {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    });
    assert_eq!(
        backlog.decide_sync(INITIAL_EPOCH, 1),
        SyncDecision::Partial
    );

    let progress = ReplicaProgress::new();
    progress.adopt_cut(INITIAL_EPOCH, 1);
    let backlog = Mutex::new(backlog);

    let mut kernel = janus_kernel::Kernel::new(janus_storage::MemoryStorageEngine::new());
    kernel.set_accepts_writes(false);
    let kernel = Mutex::new(kernel);
    let apply = std::sync::atomic::AtomicBool::new(true);
    let (stop_tx, _rx) = tokio::sync::watch::channel(false);
    let auth = janus_replication::ConfigAuthority::in_memory();

    promote_replica_with_stream(
        &kernel,
        &apply,
        &stop_tx,
        &auth,
        "127.0.0.1:9",
        &backlog,
        &progress,
    )
    .expect("promote");

    let guard = backlog.lock().expect("lock");
    assert_eq!(guard.epoch(), INITIAL_EPOCH + 1);
    assert!(guard.is_empty());
    assert_eq!(
        guard.decide_sync(INITIAL_EPOCH, 1),
        SyncDecision::Full,
        "old epoch must not partial-sync against promoted primary"
    );
    assert_eq!(progress.epoch(), INITIAL_EPOCH + 1);
    assert_eq!(progress.last_applied(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn ack_updates_peer_acked_offset() {
    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let replica_wire_addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let replica_resp_addr = replica_resp.local_addr().expect("addr").to_string();

    let (_handles, fut) =
        janus::serve_replica_ha(replica_resp, replica_wire, None, None).expect("ha");
    tokio::spawn(fut);
    thread::sleep(Duration::from_millis(50));

    let connected = TcpReplicationSink::connect(&replica_wire_addr).expect("connect");
    assert_eq!(connected.decision, SyncDecision::Full);
    let mut sink = connected.sink;
    // Full sync via Kernel bootstrap.
    {
        let mut primary = janus::build_kernel(None, None).expect("kernel");
        // Move sink into kernel for bootstrap, then recover via replicate path only:
        // use a side channel — bootstrap needs the sink; keep Arc wrapper.
        let holder: Arc<Mutex<Option<TcpReplicationSink>>> = Arc::new(Mutex::new(None));
        struct HoldSink {
            inner: Arc<Mutex<Option<TcpReplicationSink>>>,
        }
        impl ReplicationSink for HoldSink {
            fn replicate(
                &mut self,
                record: &janus_kernel::replication::ReplicationRecord,
            ) -> Result<(), ()> {
                let mut g = self.inner.lock().map_err(|_| ())?;
                g.as_mut().ok_or(())?.replicate(record)
            }
            fn send_snapshot(&mut self, bytes: &[u8]) -> Result<(), ()> {
                let mut g = self.inner.lock().map_err(|_| ())?;
                g.as_mut().ok_or(())?.send_snapshot(bytes)
            }
        }
        *holder.lock().expect("lock") = Some(sink);
        primary = primary.with_replication(Box::new(HoldSink {
            inner: Arc::clone(&holder),
        }));
        primary.bootstrap_replica().expect("bootstrap");
        assert_eq!(
            primary.execute(&Command::Set {
                key: b"ack",
                value: b"me",
            }),
            Response::Empty
        );
        wait_until(|| replica_has(&replica_resp_addr, "ack", b"$2\r\nme\r\n"));
        // Drop kernel to release HoldSink, recover sink.
        drop(primary);
        sink = holder.lock().expect("lock").take().expect("sink");
    }

    wait_until(|| sink.acked_offset() >= 1);
    assert!(
        sink.acked_offset() >= 1,
        "replica Ack must advance primary peer offset"
    );
}
