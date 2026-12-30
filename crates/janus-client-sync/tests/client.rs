use std::{
    io::{Read, Write},
    net::TcpListener as StdTcpListener,
    sync::{Arc, Mutex},
    thread,
};

use janus_client_sync::{Client, Error, RespValue};
use janus_kernel::Kernel;
use janus_storage::memory::MemoryStorageEngine;
use tokio::net::TcpListener;

async fn start_server(kernel: Kernel) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let endpoint = listener.local_addr().expect("local address").to_string();
    let server = tokio::spawn(async move {
        let _ = janus_transport::accept_loop(listener, Arc::new(Mutex::new(kernel))).await;
    });
    tokio::task::yield_now().await;
    (endpoint, server)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_executes_core_commands_against_janus_and_preserves_binary_payloads() {
    let (endpoint, server) = start_server(Kernel::new(MemoryStorageEngine::new())).await;
    let info = thread::spawn(move || {
        let mut client = Client::connect(endpoint.as_str()).expect("connect client");
        let key = [0x00, b'k', 0xff];
        let value = [b'v', 0x00, 0xff];

        client.set(&key, &value).expect("SET");
        assert_eq!(client.get(&key).expect("GET"), Some(value.to_vec()));
        assert_eq!(client.ttl(&key).expect("TTL"), -1);
        let info = client.info().expect("INFO");
        assert!(client.delete(&key).expect("DELETE existing key"));
        assert!(!client.delete(&key).expect("DELETE missing key"));
        assert_eq!(client.get(&key).expect("GET missing key"), None);
        info
    })
    .join()
    .expect("client thread");
    server.abort();

    assert!(info
        .windows(b"keyspace_hits:".len())
        .any(|part| part == b"keyspace_hits:"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_preserves_server_errors_as_a_separate_error_kind() {
    let kernel = Kernel::new(MemoryStorageEngine::new()).with_requirepass("secret");
    let (endpoint, server) = start_server(kernel).await;
    let error = thread::spawn(move || {
        let mut client = Client::connect(endpoint.as_str()).expect("connect client");
        client.get(b"key").unwrap_err()
    })
    .join()
    .expect("client thread");
    server.abort();

    assert!(matches!(error, Error::Server(message) if message.starts_with(b"NOAUTH")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_and_transaction_commands_share_connection_and_exec_keeps_server_order() {
    let kernel = Kernel::new(MemoryStorageEngine::new())
        .with_requirepass("full")
        .with_readonly_pass("reader");
    let (endpoint, server) = start_server(kernel).await;
    let results = thread::spawn(move || {
        let mut client = Client::connect(endpoint.as_str()).expect("connect client");
        let failed_auth = client.auth(b"do-not-log-this-password").unwrap_err();
        assert!(matches!(failed_auth, Error::Server(_)));
        assert!(!format!("{failed_auth:?}").contains("do-not-log-this-password"));
        client.auth(b"full").expect("AUTH");

        client.multi().expect("MULTI");
        client
            .queue_set(b"transaction-key", b"binary\0value")
            .expect("queue SET");
        assert!(matches!(
            client.get(b"transaction-key"),
            Err(Error::State(_))
        ));
        client.queue_get(b"transaction-key").expect("queue GET");
        client.queue_ttl(b"transaction-key").expect("queue TTL");
        let results = client.exec().expect("EXEC");
        assert_eq!(
            results,
            vec![
                RespValue::Simple(b"OK".to_vec()),
                RespValue::Bulk(Some(b"binary\0value".to_vec())),
                RespValue::Integer(-1),
            ]
        );

        client.multi().expect("MULTI before DISCARD");
        client
            .queue_set(b"discarded-key", b"value")
            .expect("queue SET before DISCARD");
        client.discard().expect("DISCARD");
        assert_eq!(
            client.get(b"discarded-key").expect("GET after DISCARD"),
            None
        );
        results
    })
    .join()
    .expect("client thread");
    server.abort();

    assert_eq!(results.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readonly_role_errors_are_reported_for_transaction_writes() {
    let kernel = Kernel::new(MemoryStorageEngine::new())
        .with_requirepass("full")
        .with_readonly_pass("reader");
    let (endpoint, server) = start_server(kernel).await;
    let error = thread::spawn(move || {
        let mut client = Client::connect(endpoint.as_str()).expect("connect client");
        client.auth(b"reader").expect("AUTH read-only");
        client.multi().expect("MULTI read-only");
        client
            .queue_set(b"readonly-key", b"value")
            .expect_err("read-only transaction SET should fail")
    })
    .join()
    .expect("client thread");
    server.abort();

    assert!(matches!(error, Error::Server(message) if message.starts_with(b"NOPERM")));
}

#[test]
fn client_distinguishes_connection_and_decode_failures() {
    assert!(matches!(
        Client::connect("127.0.0.1:0"),
        Err(Error::Connection(_))
    ));

    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind mock listener");
    let endpoint = listener.local_addr().expect("mock address").to_string();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept client");
        let expected_request = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
        let mut request = vec![0; expected_request.len()];
        stream.read_exact(&mut request).expect("read GET request");
        assert_eq!(request, expected_request);
        stream.write_all(b"?bad\r\n").expect("write invalid RESP");
    });

    let mut client = Client::connect(endpoint.as_str()).expect("connect mock client");
    assert!(matches!(client.get(b"key"), Err(Error::Decode(_))));
    server.join().expect("mock server thread");
}
