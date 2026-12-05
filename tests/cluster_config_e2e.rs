use janus::{serve, serve_with_cluster_config};
use janus_kernel::SlotOwnership;
use janus_protocol::SlotEndpointMap;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

async fn send(stream: &mut TcpStream, request: &[u8], response_len: usize) -> Vec<u8> {
    stream.write_all(request).await.expect("write request");
    let mut response = vec![0; response_len];
    stream
        .read_exact(&mut response)
        .await
        .expect("read response");
    response
}

#[tokio::test]
async fn configured_ownership_redirects_remote_slots_and_advertises_map() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");
    let ownership = SlotOwnership::from_slots([12182]);
    let map =
        SlotEndpointMap::from_ranges([(0u16, 8191, "janus-a:6380"), (8192, 16383, "janus-b:6380")]);
    tokio::spawn(async move {
        let _ = serve_with_cluster_config(listener, None, None, ownership, Some(map)).await;
    });

    let mut client = TcpStream::connect(address).await.expect("connect");
    assert_eq!(
        send(
            &mut client,
            b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\nv\r\n",
            5
        )
        .await,
        b"+OK\r\n"
    );
    assert_eq!(
        send(&mut client, b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n", 7).await,
        b"$1\r\nv\r\n"
    );
    assert_eq!(
        send(&mut client, b"*2\r\n$3\r\nGET\r\n$3\r\nbar\r\n", 26).await,
        b"-MOVED 5061 janus-a:6380\r\n"
    );
    let slots = send(&mut client, b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n", 86).await;
    assert_eq!(
        slots,
        b"*2\r\n*3\r\n:0\r\n:8191\r\n*2\r\n$7\r\njanus-a\r\n:6380\r\n*3\r\n:8192\r\n:16383\r\n*2\r\n$7\r\njanus-b\r\n:6380\r\n"
    );
}

#[tokio::test]
async fn default_ownership_stays_full_without_a_slot_map() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        let _ = serve(listener, None, None).await;
    });

    let mut client = TcpStream::connect(address).await.expect("connect");
    assert_eq!(
        send(
            &mut client,
            b"*3\r\n$3\r\nSET\r\n$3\r\nbar\r\n$1\r\nv\r\n",
            5
        )
        .await,
        b"+OK\r\n"
    );
    assert_eq!(
        send(&mut client, b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n", 30).await,
        b"-ERR slot map not configured\r\n"
    );
}

#[tokio::test]
async fn partial_ownership_without_a_map_keeps_the_domain_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        let _ = serve_with_cluster_config(
            listener,
            None,
            None,
            SlotOwnership::from_slots([12182]),
            None,
        )
        .await;
    });

    let mut client = TcpStream::connect(address).await.expect("connect");
    assert_eq!(
        send(&mut client, b"*2\r\n$3\r\nGET\r\n$3\r\nbar\r\n", 21).await,
        b"-ERR slot not owned\r\n"
    );
}
