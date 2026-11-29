//! TCP e2e: primary redial after channel drop — partial default, full on miss, WAIT.

use std::{
    io::{Read, Write},
    net::TcpStream,
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use janus_kernel::replication::ReplicationSink;
use janus_replication::{
    PeerProgressRegistry, ReconnectPolicy, ReconnectingTcpReplicationSink, ReplicationBacklog,
    SyncDecision, INITIAL_EPOCH,
};
use janus_types::{Command, Response};
use tokio::net::TcpListener;

fn resp_get(key: &str) -> Vec<u8> {
    format!("*2\r\n$3\r\nGET\r\n${}\r\n{key}\r\n", key.len()).into_bytes()
}

fn resp_set(key: &str, value: &str) -> Vec<u8> {
    format!(
        "*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n${}\r\n{value}\r\n",
        key.len(),
        value.len()
    )
    .into_bytes()
}

fn resp_wait(numreplicas: u64, timeout_ms: u64) -> Vec<u8> {
    let n = numreplicas.to_string();
    let t = timeout_ms.to_string();
    format!(
        "*3\r\n$4\r\nWAIT\r\n${}\r\n{n}\r\n${}\r\n{t}\r\n",
        n.len(),
        t.len()
    )
    .into_bytes()
}

fn wait_until(mut predicate: impl FnMut() -> bool) {
    for _ in 0..250 {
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

fn read_exact_resp(stream: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n];
    stream.read_exact(&mut buf).expect("read");
    buf
}

/// Sink behind a mutex so e2e can poison the TCP session mid-flight.
struct PoisonableSink {
    inner: Arc<Mutex<ReconnectingTcpReplicationSink>>,
}

impl ReplicationSink for PoisonableSink {
    fn replicate(
        &mut self,
        record: &janus_kernel::replication::ReplicationRecord,
    ) -> Result<(), ()> {
        self.inner.lock().map_err(|_| ())?.replicate(record)
    }

    fn send_snapshot(&mut self, bytes: &[u8]) -> Result<(), ()> {
        self.inner.lock().map_err(|_| ())?.send_snapshot(bytes)
    }

    fn needs_snapshot_bootstrap(&self) -> bool {
        self.inner
            .lock()
            .map(|s| s.needs_snapshot_bootstrap())
            .unwrap_or(false)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn channel_drop_automatic_redial_is_partial_without_snapshot() {
    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let replica_wire_addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let replica_resp_addr = replica_resp.local_addr().expect("addr").to_string();

    let (handles, fut) =
        janus::serve_replica_ha(replica_resp, replica_wire, None, None).expect("ha");
    tokio::spawn(fut);
    thread::sleep(Duration::from_millis(50));

    let backlog = Arc::new(Mutex::new(ReplicationBacklog::new(64)));
    let policy = ReconnectPolicy::harness();
    let (sink, decision) = {
        let peer = replica_wire_addr.clone();
        let backlog = Arc::clone(&backlog);
        tokio::task::spawn_blocking(move || {
            ReconnectingTcpReplicationSink::connect(peer, backlog, policy)
        })
        .await
        .expect("join")
        .expect("connect")
    };
    assert_eq!(decision, SyncDecision::Full);

    let held = Arc::new(Mutex::new(sink));
    let registry = Arc::new(PeerProgressRegistry::new(
        held.lock().expect("lock").backlog(),
    ));
    registry.register_peer(held.lock().expect("lock").acked_offset_handle());
    let mut primary = janus::build_kernel(None, None)
        .expect("kernel")
        .with_replication(Box::new(PoisonableSink {
            inner: Arc::clone(&held),
        }))
        .with_replication_progress(registry);
    primary.bootstrap_replica().expect("bootstrap");

    assert_eq!(
        primary.execute(&Command::Set {
            key: b"a",
            value: b"1",
        }),
        Response::Empty
    );
    wait_until(|| replica_has(&replica_resp_addr, "a", b"$1\r\n1\r\n"));
    let applied = handles.progress.last_applied();
    assert!(applied >= 1);

    // Simulate channel drop; next mutate must redial PARTIAL (no import_snapshot).
    held.lock().expect("lock").poison_channel();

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
    assert_eq!(handles.progress.epoch(), INITIAL_EPOCH);
    assert!(handles.progress.last_applied() > applied);
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_counts_replica_after_automatic_redial() {
    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let replica_wire_addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let replica_resp_addr = replica_resp.local_addr().expect("addr").to_string();

    let (_handles, fut) =
        janus::serve_replica_ha(replica_resp, replica_wire, None, None).expect("ha");
    tokio::spawn(fut);
    thread::sleep(Duration::from_millis(50));

    let backlog = Arc::new(Mutex::new(ReplicationBacklog::new(64)));
    let policy = ReconnectPolicy::harness();
    let (sink, decision) = {
        let peer = replica_wire_addr;
        let backlog = Arc::clone(&backlog);
        tokio::task::spawn_blocking(move || {
            ReconnectingTcpReplicationSink::connect(peer, backlog, policy)
        })
        .await
        .expect("join")
        .expect("connect")
    };
    assert_eq!(decision, SyncDecision::Full);

    let held = Arc::new(Mutex::new(sink));
    let registry = Arc::new(PeerProgressRegistry::new(
        held.lock().expect("lock").backlog(),
    ));
    registry.register_peer(held.lock().expect("lock").acked_offset_handle());
    let mut primary = janus::build_kernel(None, None)
        .expect("kernel")
        .with_replication(Box::new(PoisonableSink {
            inner: Arc::clone(&held),
        }))
        .with_replication_progress(registry);
    primary.bootstrap_replica().expect("bootstrap");

    assert_eq!(
        primary.execute(&Command::Set {
            key: b"w0",
            value: b"0",
        }),
        Response::Empty
    );
    wait_until(|| replica_has(&replica_resp_addr, "w0", b"$1\r\n0\r\n"));

    held.lock().expect("lock").poison_channel();

    assert_eq!(
        primary.execute(&Command::Set {
            key: b"w1",
            value: b"1",
        }),
        Response::Empty
    );
    wait_until(|| replica_has(&replica_resp_addr, "w1", b"$1\r\n1\r\n"));

    let tip = primary.tip_offset();
    let n = janus_kernel::wait_for_replicas(primary.replication_progress().as_ref(), 1, 2000, tip);
    assert!(n >= 1, "reintegrated replica must satisfy WAIT, got {n}");
}

#[tokio::test(flavor = "multi_thread")]
async fn backlog_miss_on_redial_forces_full_sync() {
    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let replica_wire_addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let replica_resp_addr = replica_resp.local_addr().expect("addr").to_string();

    let (handles, fut) =
        janus::serve_replica_ha(replica_resp, replica_wire, None, None).expect("ha");
    tokio::spawn(fut);
    thread::sleep(Duration::from_millis(50));

    let backlog = Arc::new(Mutex::new(ReplicationBacklog::new(2)));
    let policy = ReconnectPolicy::harness();
    let (sink, decision) = {
        let peer = replica_wire_addr.clone();
        let backlog = Arc::clone(&backlog);
        tokio::task::spawn_blocking(move || {
            ReconnectingTcpReplicationSink::connect(peer, backlog, policy)
        })
        .await
        .expect("join")
        .expect("connect")
    };
    assert_eq!(decision, SyncDecision::Full);

    let mut primary = janus::build_kernel(None, None)
        .expect("kernel")
        .with_replication(Box::new(sink));
    primary.bootstrap_replica().expect("bootstrap");
    assert_eq!(
        primary.execute(&Command::Set {
            key: b"keep",
            value: b"1",
        }),
        Response::Empty
    );
    wait_until(|| replica_has(&replica_resp_addr, "keep", b"$1\r\n1\r\n"));
    let peer_offset = handles.progress.last_applied();
    assert!(peer_offset >= 1);

    // Disconnect; keep shared backlog and evict the replica's offset.
    drop(primary);
    {
        let mut guard = backlog.lock().expect("lock");
        for i in 0..4u8 {
            guard.push(janus_kernel::replication::ReplicationRecord::Set {
                key: vec![b'e', i],
                value: vec![i],
            });
        }
        assert_eq!(
            guard.decide_sync(INITIAL_EPOCH, peer_offset),
            SyncDecision::Full
        );
    }

    let (sink2, decision2) = {
        let peer = replica_wire_addr;
        let backlog = Arc::clone(&backlog);
        tokio::task::spawn_blocking(move || {
            ReconnectingTcpReplicationSink::connect(peer, backlog, policy)
        })
        .await
        .expect("join")
        .expect("reconnect")
    };
    assert_eq!(decision2, SyncDecision::Full);

    // New primary: FULL bootstrap first (replica expects Snapshot), then catch-up.
    let mut primary2 = janus::build_kernel(None, None)
        .expect("kernel2")
        .with_replication(Box::new(sink2));
    primary2.bootstrap_replica().expect("full sync after miss");
    assert_eq!(
        primary2.execute(&Command::Set {
            key: b"keep",
            value: b"1",
        }),
        Response::Empty
    );
    assert_eq!(
        primary2.execute(&Command::Set {
            key: b"new",
            value: b"9",
        }),
        Response::Empty
    );

    wait_until(|| {
        replica_has(&replica_resp_addr, "keep", b"$1\r\n1\r\n")
            && replica_has(&replica_resp_addr, "new", b"$1\r\n9\r\n")
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn composition_serve_primary_reconnect_policy_wires_wait() {
    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let replica_wire_addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let primary_resp = TcpListener::bind("127.0.0.1:0").await.expect("primary");
    let primary_resp_addr = primary_resp.local_addr().expect("addr").to_string();

    let (_handles, fut) =
        janus::serve_replica_ha(replica_resp, replica_wire, None, None).expect("ha");
    tokio::spawn(fut);
    thread::sleep(Duration::from_millis(50));

    let peer = replica_wire_addr;
    tokio::spawn(async move {
        let _ = janus::serve_primary_with_reconnect(
            primary_resp,
            &peer,
            None,
            None,
            ReconnectPolicy::harness(),
        )
        .await;
    });
    thread::sleep(Duration::from_millis(120));

    let mut client = TcpStream::connect(&primary_resp_addr).expect("connect");
    client.write_all(&resp_set("c", "1")).expect("set");
    assert_eq!(read_exact_resp(&mut client, 5), b"+OK\r\n");
    client.write_all(&resp_wait(1, 2000)).expect("wait");
    let reply = read_exact_resp(&mut client, 4);
    assert_eq!(&reply[..2], b":1");
}
