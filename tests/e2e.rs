//! TCP e2e harness (no redis-cli): Tokio accept loop, real read/write.

use std::{
    io::{Read, Write},
    net::TcpStream,
    path::PathBuf,
    sync::{Arc, Barrier, Mutex},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::net::TcpListener;

use janus_kernel::Kernel;
use janus_protocol::RespProtocol;
use janus_serializer::{DecodeOutcome, Serializer};
use janus_storage::memory::MemoryStorageEngine;
use janus_types::{Command, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Copy)]
struct LineSerializer;

impl Serializer for LineSerializer {
    fn encode(&self, response: &Response) -> Vec<u8> {
        match response {
            Response::Empty => b"OK\n".to_vec(),
            Response::Queued => b"QUEUED\n".to_vec(),
            Response::Value(None) => b"NULL\n".to_vec(),
            Response::Value(Some(value)) => {
                let mut output = b"VALUE ".to_vec();
                output.extend_from_slice(value);
                output.push(b'\n');
                output
            }
            Response::Deleted(deleted) => format!("DELETED {}\n", u8::from(*deleted)).into_bytes(),
            Response::Integer(value) => format!("INTEGER {value}\n").into_bytes(),
            Response::Array(items) => items.iter().flat_map(|item| self.encode(item)).collect(),
            Response::Error(message) => format!("ERROR {message}\n").into_bytes(),
        }
    }

    fn decode_one<'a>(&self, input: &'a [u8]) -> DecodeOutcome<'a> {
        let Some(end) = input.iter().position(|byte| *byte == b'\n') else {
            return DecodeOutcome::Incomplete;
        };
        let mut fields = input[..end].split(|byte| *byte == b' ');
        let Some(verb) = fields.next() else {
            return DecodeOutcome::Invalid {
                message: "empty command",
            };
        };
        match verb {
            b"SET" => match (fields.next(), fields.next(), fields.next()) {
                (Some(key), Some(value), None) => DecodeOutcome::Ok {
                    command: Command::Set { key, value },
                    consumed: end + 1,
                },
                _ => DecodeOutcome::Invalid {
                    message: "SET arity",
                },
            },
            b"GET" => match (fields.next(), fields.next()) {
                (Some(key), None) => DecodeOutcome::Ok {
                    command: Command::Get { key },
                    consumed: end + 1,
                },
                _ => DecodeOutcome::Invalid {
                    message: "GET arity",
                },
            },
            _ => DecodeOutcome::UnknownCommand {
                name: verb.to_vec(),
            },
        }
    }
}

#[tokio::test]
async fn custom_serializer_factory_serves_each_connection() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr").to_string();
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&factory_calls);
    tokio::spawn(async move {
        let _ = janus::serve_with_protocol(listener, None, None, move |kernel| {
            calls.fetch_add(1, Ordering::SeqCst);
            RespProtocol::shared(kernel, LineSerializer)
        })
        .await;
    });

    for _ in 0..2 {
        let mut client = tokio::net::TcpStream::connect(&addr)
            .await
            .expect("connect");
        client
            .write_all(b"SET key value\nGET key\n")
            .await
            .expect("write");
        let mut response = [0u8; 15];
        client
            .read_exact(&mut response)
            .await
            .expect("read response");
        assert_eq!(&response, b"OK\nVALUE value\n");
    }
    assert_eq!(factory_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn transport_fragmented_frame_two_reads_completes() {
    let addr = start_server_with_kernel(Kernel::new(MemoryStorageEngine::new())).await;
    let mut client = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let split = 12;
    client.write_all(&SET_KEY_VALUE[..split]).await.expect("write1");
    thread::sleep(Duration::from_millis(30));
    client.write_all(&SET_KEY_VALUE[split..]).await.expect("write2");

    let mut ok = [0u8; 5];
    client.read_exact(&mut ok).await.expect("read ok");
    assert_eq!(&ok, b"+OK\r\n");
}

#[tokio::test]
async fn transport_eof_ends_run_without_panic() {
    let addr = start_server_with_kernel(Kernel::new(MemoryStorageEngine::new())).await;
    let client = tokio::net::TcpStream::connect(addr).await.expect("connect");
    drop(client);
    tokio::task::yield_now().await;
}

async fn start_server() -> String {
    start_server_with_dbfile(None).await
}

async fn start_server_with_dbfile(dbfile: Option<PathBuf>) -> String {
    start_server_with_persistence(dbfile, None).await
}

async fn start_server_with_wal(wal: Option<PathBuf>) -> String {
    start_server_with_persistence(None, wal).await
}

async fn start_server_with_persistence(
    dbfile: Option<PathBuf>,
    wal: Option<PathBuf>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr").to_string();
    tokio::spawn(async move {
        let _ = janus::serve(listener, dbfile, wal).await;
    });
    // Brief yield so accept is ready
    tokio::task::yield_now().await;
    std::thread::sleep(Duration::from_millis(20));
    addr
}

async fn start_server_with_requirepass(password: &str) -> String {
    start_server_with_kernel(Kernel::new(MemoryStorageEngine::new()).with_requirepass(password)).await
}

async fn start_server_with_kernel(kernel: Kernel) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr").to_string();
    tokio::spawn(async move {
        let _ = janus_transport::accept_loop(listener, Arc::new(Mutex::new(kernel))).await;
    });
    tokio::task::yield_now().await;
    std::thread::sleep(Duration::from_millis(20));
    addr
}

fn temp_dbfile(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut path = std::env::temp_dir();
    path.push(format!(
        "janus-f304-e2e-{}-{}-{label}.snap",
        std::process::id(),
        nanos
    ));
    let _ = std::fs::remove_file(&path);
    path
}

fn temp_wal(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut path = std::env::temp_dir();
    path.push(format!(
        "janus-f403-e2e-{}-{}-{label}.wal",
        std::process::id(),
        nanos
    ));
    let _ = std::fs::remove_file(&path);
    path
}

fn connect(addr: &str) -> TcpStream {
    let mut last = None;
    for _ in 0..50 {
        match TcpStream::connect(addr) {
            Ok(s) => {
                s.set_read_timeout(Some(Duration::from_secs(2)))
                    .expect("read timeout");
                s.set_write_timeout(Some(Duration::from_secs(2)))
                    .expect("write timeout");
                return s;
            }
            Err(e) => {
                last = Some(e);
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
    panic!("connect failed: {last:?}");
}

fn read_exact(stream: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n];
    stream.read_exact(&mut buf).expect("read_exact");
    buf
}

/// Read one RESP simple line ending in `\r\n` (e.g. `:2\r\n`).
fn read_crlf_line(stream: &mut TcpStream) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        stream.read_exact(&mut byte).expect("read byte");
        buf.push(byte[0]);
        if buf.len() >= 2 && buf[buf.len() - 2] == b'\r' && buf[buf.len() - 1] == b'\n' {
            break;
        }
        assert!(buf.len() < 64, "line too long: {buf:?}");
    }
    buf
}

fn parse_resp_integer(line: &[u8]) -> i64 {
    assert!(line.starts_with(b":") && line.ends_with(b"\r\n"), "{line:?}");
    let body = &line[1..line.len() - 2];
    std::str::from_utf8(body)
        .expect("utf8")
        .parse()
        .expect("integer")
}

/// Read one RESP bulk string (`$len\r\n…\r\n`); returns payload bytes (no framing).
fn read_bulk_payload(stream: &mut TcpStream) -> Vec<u8> {
    let header = read_crlf_line(stream);
    assert!(header.starts_with(b"$"), "expected bulk header, got {header:?}");
    let len: usize = std::str::from_utf8(&header[1..header.len() - 2])
        .expect("utf8")
        .parse()
        .expect("bulk len");
    let payload = read_exact(stream, len);
    assert_eq!(read_exact(stream, 2), b"\r\n");
    payload
}

const SET_KEY_VALUE: &[u8] = b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
const SET_ALPHA: &[u8] = b"*3\r\n$3\r\nSET\r\n$5\r\nalpha\r\n$1\r\na\r\n";
const SET_BETA: &[u8] = b"*3\r\n$3\r\nSET\r\n$4\r\nbeta\r\n$1\r\nb\r\n";
const SCAN_FIRST: &[u8] = b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nCOUNT\r\n$1\r\n1\r\n";
const SCAN_SECOND: &[u8] = b"*4\r\n$4\r\nSCAN\r\n$1\r\n1\r\n$5\r\nCOUNT\r\n$1\r\n1\r\n";
const GET_KEY: &[u8] = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
const GET_MISSING: &[u8] = b"*2\r\n$3\r\nGET\r\n$7\r\nmissing\r\n";
const INFO: &[u8] = b"*1\r\n$4\r\nINFO\r\n";
const TRACES: &[u8] = b"*1\r\n$6\r\nTRACES\r\n";
const EXPIRE_KEY_2: &[u8] = b"*3\r\n$6\r\nEXPIRE\r\n$3\r\nkey\r\n$1\r\n2\r\n";
const EXPIRE_KEY_1: &[u8] = b"*3\r\n$6\r\nEXPIRE\r\n$3\r\nkey\r\n$1\r\n1\r\n";
const EXPIRE_KEY_30: &[u8] = b"*3\r\n$6\r\nEXPIRE\r\n$3\r\nkey\r\n$2\r\n30\r\n";
const TTL_KEY: &[u8] = b"*2\r\n$3\r\nTTL\r\n$3\r\nkey\r\n";
const DEL_KEY: &[u8] = b"*2\r\n$3\r\nDEL\r\n$3\r\nkey\r\n";
const SAVE: &[u8] = b"*1\r\n$4\r\nSAVE\r\n";

/// A2 / V1-SCOPE: SET + GET on the same connection.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_set_then_get_same_connection() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 11), b"$5\r\nvalue\r\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_scan_returns_resp_pages_with_next_cursor() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    for set in [SET_BETA, SET_ALPHA] {
        client.write_all(set).unwrap();
        assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
    }

    client.write_all(SCAN_FIRST).unwrap();
    let first = b"*2\r\n$1\r\n1\r\n*1\r\n$5\r\nalpha\r\n";
    assert_eq!(read_exact(&mut client, first.len()), first);

    client.write_all(SCAN_SECOND).unwrap();
    let second = b"*2\r\n$1\r\n0\r\n*1\r\n$4\r\nbeta\r\n";
    assert_eq!(read_exact(&mut client, second.len()), second);
}

/// A3 / V1-SCOPE sequence: SET a, SET b, GET a, GET b, DEL a, GET a.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_set_get_delete_sequence() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    let set_a = b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n";
    let set_b = b"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n";
    let get_a = b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n";
    let get_b = b"*2\r\n$3\r\nGET\r\n$1\r\nb\r\n";
    let del_a = b"*2\r\n$3\r\nDEL\r\n$1\r\na\r\n";

    client.write_all(set_a).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(set_b).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(get_a).unwrap();
    assert_eq!(read_exact(&mut client, 7), b"$1\r\n1\r\n");

    client.write_all(get_b).unwrap();
    assert_eq!(read_exact(&mut client, 7), b"$1\r\n2\r\n");

    client.write_all(del_a).unwrap();
    assert_eq!(read_exact(&mut client, 4), b":1\r\n");

    client.write_all(get_a).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"$-1\r\n");
}

/// A4 — several RESP frames in one client write → all answered in order.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_multi_message_single_write() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    let set_a = b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n";
    let set_b = b"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n";
    let get_a = b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n";
    let get_b = b"*2\r\n$3\r\nGET\r\n$1\r\nb\r\n";

    let mut payload = Vec::new();
    payload.extend_from_slice(set_a);
    payload.extend_from_slice(set_b);
    payload.extend_from_slice(get_a);
    payload.extend_from_slice(get_b);
    client.write_all(&payload).unwrap();

    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
    assert_eq!(read_exact(&mut client, 7), b"$1\r\n1\r\n");
    assert_eq!(read_exact(&mut client, 7), b"$1\r\n2\r\n");
}

/// A5 — one RESP frame split across two client writes.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_fragmented_frame_two_writes() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    let split = 12;
    client.write_all(&SET_KEY_VALUE[..split]).unwrap();
    client.flush().unwrap();
    // Force a separate TCP segment / server read boundary.
    thread::sleep(Duration::from_millis(30));
    client.write_all(&SET_KEY_VALUE[split..]).unwrap();

    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 11), b"$5\r\nvalue\r\n");
}

/// A1 — process accepts a TCP connection (smoke).
#[tokio::test(flavor = "multi_thread")]
async fn e2e_accepts_connection() {
    let addr = start_server().await;
    let _client = connect(&addr);
}

/// V2-SCOPE: SET → EXPIRE → TTL remaining → GET hit (before deadline).
#[tokio::test(flavor = "multi_thread")]
async fn e2e_expire_ttl_then_get_before_deadline() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(EXPIRE_KEY_2).unwrap();
    assert_eq!(read_exact(&mut client, 4), b":1\r\n");

    client.write_all(TTL_KEY).unwrap();
    let ttl = parse_resp_integer(&read_crlf_line(&mut client));
    assert!((1..=2).contains(&ttl), "ttl={ttl}");

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 11), b"$5\r\nvalue\r\n");
}

/// V2-SCOPE: after short TTL elapses, GET is null and TTL is -2.
/// Uses wall-clock EXPIRE 1 + sleep (SystemClock on the server).
#[tokio::test(flavor = "multi_thread")]
async fn e2e_get_and_ttl_after_expire() {
    let addr = start_server().await;
    let mut client = connect(&addr);
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(EXPIRE_KEY_1).unwrap();
    assert_eq!(read_exact(&mut client, 4), b":1\r\n");

    thread::sleep(Duration::from_millis(1100));

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"$-1\r\n");

    client.write_all(TTL_KEY).unwrap();
    assert_eq!(parse_resp_integer(&read_crlf_line(&mut client)), -2);
}

/// V3-SCOPE: SET → SAVE → second server boots same dbfile → GET hit.
/// Strategy: two accept loops on different ports, shared tempfile (boot path).
#[tokio::test(flavor = "multi_thread")]
async fn e2e_save_then_restore_get() {
    let dbfile = temp_dbfile("value");
    let addr1 = start_server_with_dbfile(Some(dbfile.clone())).await;
    let mut client = connect(&addr1);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(SAVE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
    drop(client);

    let addr2 = start_server_with_dbfile(Some(dbfile.clone())).await;
    let mut restored = connect(&addr2);
    restored.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut restored, 11), b"$5\r\nvalue\r\n");

    let _ = std::fs::remove_file(&dbfile);
}

/// V3-SCOPE: SET → EXPIRE → SAVE → restore → GET + TTL > 0.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_save_restore_preserves_ttl() {
    let dbfile = temp_dbfile("ttl");
    let addr1 = start_server_with_dbfile(Some(dbfile.clone())).await;
    let mut client = connect(&addr1);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(EXPIRE_KEY_30).unwrap();
    assert_eq!(read_exact(&mut client, 4), b":1\r\n");

    client.write_all(SAVE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
    drop(client);

    let addr2 = start_server_with_dbfile(Some(dbfile.clone())).await;
    let mut restored = connect(&addr2);
    restored.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut restored, 11), b"$5\r\nvalue\r\n");

    restored.write_all(TTL_KEY).unwrap();
    let ttl = parse_resp_integer(&read_crlf_line(&mut restored));
    assert!(ttl > 0, "ttl={ttl}");

    let _ = std::fs::remove_file(&dbfile);
}

/// V4-SCOPE: SET (no SAVE) → second server boots same wal → GET hit.
/// Strategy: two accept loops on different ports, shared tempfile (first may stay alive).
#[tokio::test(flavor = "multi_thread")]
async fn e2e_wal_recovery_get() {
    let wal = temp_wal("value");
    let addr1 = start_server_with_wal(Some(wal.clone())).await;
    let mut client = connect(&addr1);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
    drop(client);

    let addr2 = start_server_with_wal(Some(wal.clone())).await;
    let mut restored = connect(&addr2);
    restored.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut restored, 11), b"$5\r\nvalue\r\n");

    let _ = std::fs::remove_file(&wal);
}

/// V4-SCOPE: SET → EXPIRE → recovery → GET + TTL > 0.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_wal_recovery_preserves_ttl() {
    let wal = temp_wal("ttl");
    let addr1 = start_server_with_wal(Some(wal.clone())).await;
    let mut client = connect(&addr1);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(EXPIRE_KEY_30).unwrap();
    assert_eq!(read_exact(&mut client, 4), b":1\r\n");
    drop(client);

    let addr2 = start_server_with_wal(Some(wal.clone())).await;
    let mut restored = connect(&addr2);
    restored.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut restored, 11), b"$5\r\nvalue\r\n");

    restored.write_all(TTL_KEY).unwrap();
    let ttl = parse_resp_integer(&read_crlf_line(&mut restored));
    assert!(ttl > 0, "ttl={ttl}");

    let _ = std::fs::remove_file(&wal);
}

/// V4-SCOPE: SET → DEL → recovery → GET miss.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_wal_recovery_delete() {
    let wal = temp_wal("delete");
    let addr1 = start_server_with_wal(Some(wal.clone())).await;
    let mut client = connect(&addr1);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(DEL_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 4), b":1\r\n");
    drop(client);

    let addr2 = start_server_with_wal(Some(wal.clone())).await;
    let mut restored = connect(&addr2);
    restored.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut restored, 5), b"$-1\r\n");

    let _ = std::fs::remove_file(&wal);
}

/// V5-SCOPE: client A SET → client B GET on the same server → hit.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_two_clients_set_get_shared_store() {
    let addr = start_server().await;
    let barrier = Arc::new(Barrier::new(2));

    let addr_a = addr.clone();
    let barrier_a = Arc::clone(&barrier);
    let a = thread::spawn(move || {
        let mut client = connect(&addr_a);
        client.write_all(SET_KEY_VALUE).unwrap();
        assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
        barrier_a.wait();
    });

    let addr_b = addr.clone();
    let barrier_b = Arc::clone(&barrier);
    let b = thread::spawn(move || {
        barrier_b.wait();
        let mut client = connect(&addr_b);
        client.write_all(GET_KEY).unwrap();
        assert_eq!(read_exact(&mut client, 11), b"$5\r\nvalue\r\n");
    });

    a.join().expect("client A");
    b.join().expect("client B");
}

/// V5-SCOPE: two clients interleave SET/GET on distinct keys.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_two_clients_interleaved_distinct_keys() {
    let addr = start_server().await;
    let mut handles = Vec::new();
    for (key, value) in [(b"a", b"1"), (b"b", b"2")] {
        let addr = addr.clone();
        handles.push(thread::spawn(move || {
            let set = format!(
                "*3\r\n$3\r\nSET\r\n$1\r\n{}\r\n$1\r\n{}\r\n",
                std::str::from_utf8(key).unwrap(),
                std::str::from_utf8(value).unwrap()
            );
            let get = format!(
                "*2\r\n$3\r\nGET\r\n$1\r\n{}\r\n",
                std::str::from_utf8(key).unwrap()
            );
            let expected = format!("$1\r\n{}\r\n", std::str::from_utf8(value).unwrap());
            let mut client = connect(&addr);
            for _ in 0..25 {
                client.write_all(set.as_bytes()).unwrap();
                assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");
                client.write_all(get.as_bytes()).unwrap();
                assert_eq!(
                    read_exact(&mut client, expected.len()),
                    expected.as_bytes()
                );
            }
        }));
    }
    for h in handles {
        h.join().expect("client");
    }
}

const MULTI: &[u8] = b"*1\r\n$5\r\nMULTI\r\n";
const EXEC: &[u8] = b"*1\r\n$4\r\nEXEC\r\n";
const DISCARD: &[u8] = b"*1\r\n$7\r\nDISCARD\r\n";

/// MULTI → SET same-slot keys (hash tags) → EXEC → GET both hit.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_multi_exec_get_hits() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    // `{t}a` / `{t}b` share a slot; bare `a`/`b` would be CROSSSLOT on EXEC.
    let set_a = b"*3\r\n$3\r\nSET\r\n$4\r\n{t}a\r\n$1\r\n1\r\n";
    let set_b = b"*3\r\n$3\r\nSET\r\n$4\r\n{t}b\r\n$1\r\n2\r\n";
    let get_a = b"*2\r\n$3\r\nGET\r\n$4\r\n{t}a\r\n";
    let get_b = b"*2\r\n$3\r\nGET\r\n$4\r\n{t}b\r\n";

    client.write_all(MULTI).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(set_a).unwrap();
    assert_eq!(read_exact(&mut client, 9), b"+QUEUED\r\n");

    client.write_all(set_b).unwrap();
    assert_eq!(read_exact(&mut client, 9), b"+QUEUED\r\n");

    client.write_all(EXEC).unwrap();
    assert_eq!(read_exact(&mut client, 14), b"*2\r\n+OK\r\n+OK\r\n");

    client.write_all(get_a).unwrap();
    assert_eq!(read_exact(&mut client, 7), b"$1\r\n1\r\n");

    client.write_all(get_b).unwrap();
    assert_eq!(read_exact(&mut client, 7), b"$1\r\n2\r\n");
}

/// V9-SCOPE: MULTI → SET → DISCARD → GET miss (queue not applied).
#[tokio::test(flavor = "multi_thread")]
async fn e2e_multi_discard_does_not_apply() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    client.write_all(MULTI).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 9), b"+QUEUED\r\n");

    client.write_all(DISCARD).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"$-1\r\n");
}

/// V10-SCOPE: SET → GET hit → GET miss → INFO counters coherent.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_info_reports_hit_and_miss_counters() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 11), b"$5\r\nvalue\r\n");

    client.write_all(GET_MISSING).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"$-1\r\n");

    client.write_all(INFO).unwrap();
    let payload = read_bulk_payload(&mut client);
    let text = String::from_utf8(payload).expect("utf8 info");
    // SET + GET hit + GET miss + INFO = 4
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
    assert!(
        text.starts_with("# Stats\n"),
        "missing section header in {text}"
    );
}

/// V11-SCOPE: SET → GET → TRACES spans in order.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_traces_reports_set_get_spans() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 11), b"$5\r\nvalue\r\n");

    client.write_all(TRACES).unwrap();
    let payload = read_bulk_payload(&mut client);
    let text = String::from_utf8(payload).expect("utf8 traces");
    assert!(
        text.starts_with("# Traces\n"),
        "missing section header in {text}"
    );
    let lines: Vec<&str> = text.lines().collect();
    assert!(
        lines.iter().any(|l| *l == "1 SET"),
        "missing SET span in {text}"
    );
    assert!(
        lines.iter().any(|l| *l == "2 GET"),
        "missing GET span in {text}"
    );
    assert!(
        lines.iter().any(|l| *l == "3 TRACES"),
        "missing TRACES span in {text}"
    );
}

const AUTH_OK: &[u8] = b"*2\r\n$4\r\nAUTH\r\n$6\r\ns3cret\r\n";
const AUTH_WRONG: &[u8] = b"*2\r\n$4\r\nAUTH\r\n$5\r\nwrong\r\n";
const NOAUTH: &[u8] = b"-NOAUTH Authentication required.\r\n";
const ERR_INVALID_PASSWORD: &[u8] = b"-ERR invalid password\r\n";

/// V12-SCOPE: requirepass → GET NOAUTH → AUTH wrong ERR → AUTH ok → GET/SET work.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_auth_gates_until_password_matches() {
    let addr = start_server_with_requirepass("s3cret").await;
    let mut client = connect(&addr);

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, NOAUTH.len()), NOAUTH);

    client.write_all(AUTH_WRONG).unwrap();
    assert_eq!(
        read_exact(&mut client, ERR_INVALID_PASSWORD.len()),
        ERR_INVALID_PASSWORD
    );

    client.write_all(AUTH_OK).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"$-1\r\n");

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    client.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut client, 11), b"$5\r\nvalue\r\n");
}

/// V12-SCOPE: authentication is per connection, not global.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_auth_is_per_connection() {
    let addr = start_server_with_requirepass("s3cret").await;
    let mut first = connect(&addr);
    let mut second = connect(&addr);

    first.write_all(AUTH_OK).unwrap();
    assert_eq!(read_exact(&mut first, 5), b"+OK\r\n");
    first.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut first, 5), b"+OK\r\n");

    second.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut second, NOAUTH.len()), NOAUTH);
}

/// V12-SCOPE: without requirepass the server stays open; AUTH → ERR.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_auth_without_requirepass_is_error() {
    let addr = start_server().await;
    let mut client = connect(&addr);

    client.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut client, 5), b"+OK\r\n");

    let expected: &[u8] = b"-ERR AUTH called without any password configured\r\n";
    client.write_all(AUTH_OK).unwrap();
    assert_eq!(read_exact(&mut client, expected.len()), expected);
}

const AUTH_FULL: &[u8] = b"*2\r\n$4\r\nAUTH\r\n$4\r\nfull\r\n";
const AUTH_RO: &[u8] = b"*2\r\n$4\r\nAUTH\r\n$2\r\nro\r\n";
const NOPERM: &[u8] = b"-NOPERM this connection is read-only\r\n";

async fn start_server_with_roles() -> String {
    start_server_with_kernel(
        Kernel::new(MemoryStorageEngine::new())
            .with_requirepass("full")
            .with_readonly_pass("ro"),
    )
    .await
}

/// V13-SCOPE: read-only connection reads, writes get NOPERM (not queued in
/// MULTI); a full connection writes and the read-only one sees the value.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_readonly_role_reads_and_gets_noperm_on_writes() {
    let addr = start_server_with_roles().await;
    let mut ro = connect(&addr);

    ro.write_all(AUTH_RO).unwrap();
    assert_eq!(read_exact(&mut ro, 5), b"+OK\r\n");
    ro.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut ro, 5), b"$-1\r\n");
    ro.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut ro, NOPERM.len()), NOPERM);

    ro.write_all(MULTI).unwrap();
    assert_eq!(read_exact(&mut ro, 5), b"+OK\r\n");
    ro.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut ro, NOPERM.len()), NOPERM);
    ro.write_all(EXEC).unwrap();
    assert_eq!(read_exact(&mut ro, 4), b"*0\r\n");

    let mut full = connect(&addr);
    full.write_all(AUTH_FULL).unwrap();
    assert_eq!(read_exact(&mut full, 5), b"+OK\r\n");
    full.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut full, 5), b"+OK\r\n");

    ro.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut ro, 11), b"$5\r\nvalue\r\n");
}

/// V13-SCOPE: roles are per connection on the same server.
#[tokio::test(flavor = "multi_thread")]
async fn e2e_two_connections_with_different_roles() {
    let addr = start_server_with_roles().await;
    let mut full = connect(&addr);
    let mut ro = connect(&addr);

    full.write_all(AUTH_FULL).unwrap();
    assert_eq!(read_exact(&mut full, 5), b"+OK\r\n");
    ro.write_all(AUTH_RO).unwrap();
    assert_eq!(read_exact(&mut ro, 5), b"+OK\r\n");

    full.write_all(SET_KEY_VALUE).unwrap();
    assert_eq!(read_exact(&mut full, 5), b"+OK\r\n");
    ro.write_all(DEL_KEY).unwrap();
    assert_eq!(read_exact(&mut ro, NOPERM.len()), NOPERM);
    ro.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut ro, 11), b"$5\r\nvalue\r\n");

    full.write_all(DEL_KEY).unwrap();
    assert_eq!(read_exact(&mut full, 4), b":1\r\n");
    ro.write_all(GET_KEY).unwrap();
    assert_eq!(read_exact(&mut ro, 5), b"$-1\r\n");
}
