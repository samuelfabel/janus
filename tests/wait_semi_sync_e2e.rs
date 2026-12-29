//! TCP e2e: RESP `WAIT` semi-sync against replica Ack offsets (F19-02).

use std::{
    io::{Read, Write},
    net::TcpStream,
    sync::{Arc, Mutex},
    thread,
    time::Duration,
};

use janus_replication::{
    PeerProgressRegistry, ReplicaProgress, ReplicationBacklog, SyncDecision, TcpReplicationSink,
};
use janus_types::{Command, Response};
use tokio::net::TcpListener;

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

fn resp_multi() -> Vec<u8> {
    b"*1\r\n$5\r\nMULTI\r\n".to_vec()
}

fn read_exact_resp(stream: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n];
    stream.read_exact(&mut buf).expect("read");
    buf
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

#[tokio::test(flavor = "multi_thread")]
async fn wait_with_replica_returns_at_least_one_after_set() {
    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let replica_wire_addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let primary_resp = TcpListener::bind("127.0.0.1:0").await.expect("primary");
    let primary_resp_addr = primary_resp.local_addr().expect("addr").to_string();

    let (_handles, fut) =
        janus::serve_replica_ha(replica_resp, replica_wire, None, None).expect("ha");
    tokio::spawn(fut);
    thread::sleep(Duration::from_millis(50));

    let peer = replica_wire_addr.clone();
    tokio::spawn(async move {
        let _ = janus::serve_primary(primary_resp, &peer, None, None).await;
    });
    thread::sleep(Duration::from_millis(80));

    let mut client = TcpStream::connect(&primary_resp_addr).expect("connect");
    client
        .write_all(&resp_set("k", "v"))
        .expect("set");
    assert_eq!(read_exact_resp(&mut client, 5), b"+OK\r\n");

    client
        .write_all(&resp_wait(1, 2000))
        .expect("wait");
    let reply = read_exact_resp(&mut client, 4);
    assert_eq!(&reply[..2], b":1", "expected Integer >= 1, got {:?}", reply);
    assert_eq!(&reply[2..], b"\r\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_without_replica_returns_zero() {
    let primary_resp = TcpListener::bind("127.0.0.1:0").await.expect("primary");
    let primary_resp_addr = primary_resp.local_addr().expect("addr").to_string();
    tokio::spawn(async move {
        let _ = janus::serve(primary_resp, None, None).await;
    });
    thread::sleep(Duration::from_millis(40));

    let mut client = TcpStream::connect(&primary_resp_addr).expect("connect");
    client
        .write_all(&resp_wait(1, 100))
        .expect("wait");
    assert_eq!(read_exact_resp(&mut client, 4), b":0\r\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_inside_multi_is_rejected() {
    let primary_resp = TcpListener::bind("127.0.0.1:0").await.expect("primary");
    let primary_resp_addr = primary_resp.local_addr().expect("addr").to_string();
    tokio::spawn(async move {
        let _ = janus::serve(primary_resp, None, None).await;
    });
    thread::sleep(Duration::from_millis(40));

    let mut client = TcpStream::connect(&primary_resp_addr).expect("connect");
    client.write_all(&resp_multi()).expect("multi");
    assert_eq!(read_exact_resp(&mut client, 5), b"+OK\r\n");
    client
        .write_all(&resp_wait(1, 100))
        .expect("wait");
    let mut buf = vec![0u8; 64];
    let n = client.read(&mut buf).expect("read");
    let reply = std::str::from_utf8(&buf[..n]).expect("utf8");
    assert!(
        reply.starts_with("-ERR WAIT inside MULTI"),
        "unexpected reply: {reply}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_zero_timeout_checks_immediately() {
    let replica_wire = TcpListener::bind("127.0.0.1:0").await.expect("wire");
    let replica_wire_addr = replica_wire.local_addr().expect("addr").to_string();
    let replica_resp = TcpListener::bind("127.0.0.1:0").await.expect("resp");
    let _ = ReplicaProgress::new();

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

    let registry = Arc::new(PeerProgressRegistry::new(Arc::clone(&backlog)));
    registry.register_peer(connected.sink.acked_offset_handle());
    let mut primary = janus::build_kernel(None, None)
        .expect("kernel")
        .with_replication(Box::new(connected.sink))
        .with_replication_progress(registry);
    primary.bootstrap_replica().expect("full sync");

    // Write while holding exclusive access — Ack may lag; timeout 0 must not hang.
    assert_eq!(
        primary.execute(&Command::Set {
            key: b"late",
            value: b"1",
        }),
        Response::Empty
    );
    let tip = primary.tip_offset();
    assert!(tip >= 1);
    let start = std::time::Instant::now();
    let reply = primary.execute(&Command::Wait {
        numreplicas: 1,
        timeout_ms: 0,
    });
    assert!(start.elapsed() < Duration::from_millis(200));
    // May be 0 or 1 depending on Ack race; must be an Integer.
    match reply {
        Response::Integer(n) => assert!(n == 0 || n == 1, "n={n}"),
        other => panic!("unexpected {other:?}"),
    }
    // Eventually the replica should catch up (sanity for the harness).
    wait_until(|| handles.progress.last_applied() >= tip);
}
