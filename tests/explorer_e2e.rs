use std::{
    io::Write,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
};

use janus_kernel::Kernel;
use janus_storage::memory::MemoryStorageEngine;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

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

async fn seed_value(endpoint: &str) {
    let mut stream = TcpStream::connect(endpoint)
        .await
        .expect("connect seed client");
    stream
        .write_all(b"*3\r\n$3\r\nSET\r\n$5\r\nalpha\r\n$5\r\nvalue\r\n")
        .await
        .expect("write SET");
    let mut response = [0; 5];
    stream
        .read_exact(&mut response)
        .await
        .expect("read SET response");
    assert_eq!(&response, b"+OK\r\n");
}

fn run_explorer(
    endpoint: &str,
    commands: &str,
    env_endpoint: Option<&str>,
) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_janus-explorer"));
    command
        .arg("--endpoint")
        .arg(endpoint)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(env_endpoint) = env_endpoint {
        command.env("JANUS_ENDPOINT", env_endpoint);
    }
    let mut child = command.spawn().expect("spawn explorer");
    child
        .stdin
        .take()
        .expect("explorer stdin")
        .write_all(commands.as_bytes())
        .expect("write explorer commands");
    child.wait_with_output().expect("wait for explorer")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explorer_reads_get_ttl_info_and_missing_keys_from_janus() {
    let kernel = Kernel::new(MemoryStorageEngine::new());
    let (endpoint, server) = start_server(kernel).await;
    seed_value(&endpoint).await;

    let output = run_explorer(
        &endpoint,
        "get alpha\nttl alpha\nget missing\ninfo\nquit\n",
        Some("127.0.0.1:0"),
    );
    server.abort();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("value"), "stdout: {stdout}");
    assert!(stdout.contains("-1"), "stdout: {stdout}");
    assert!(stdout.contains("(nil)"), "stdout: {stdout}");
    assert!(stdout.contains("keyspace_hits:"), "stdout: {stdout}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_resp_errors_do_not_close_the_prompt() {
    let kernel = Kernel::new(MemoryStorageEngine::new()).with_requirepass("secret");
    let (endpoint, server) = start_server(kernel).await;
    let output = run_explorer(&endpoint, "get alpha\nget beta\nquit\n", None);
    server.abort();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(stdout.matches("NOAUTH").count(), 2, "stdout: {stdout}");
}

#[test]
fn unavailable_server_exits_with_a_clear_error() {
    let output = run_explorer("127.0.0.1:0", "", None);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("could not connect"));
}
