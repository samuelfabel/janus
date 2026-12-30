# Janus

![CI](https://img.shields.io/github/actions/workflow/status/samuelfabel/janus/ci.yml?branch=main&label=CI)
![License](https://img.shields.io/github/license/samuelfabel/janus)

A modular **data kernel** written in Rust.

Janus explores protocols, storage engines, and cache building blocks behind a small execution core — not as a drop-in replacement for existing databases.

## Overview

- Layered design: transport, protocol, serializer, kernel, storage
- First milestone targets TCP + RESP + in-memory key/value (`SET` / `GET` / `DELETE` / `EXPIRE` / `TTL` / `SAVE` / `MULTI` / `EXEC` / `DISCARD` / `INFO` / `TRACES` / `AUTH` / `WAIT`)
- Modular storage: `StorageEngine` trait + `Box<dyn StorageEngine>` in the Kernel (dependency inversion)
- Default plugin: `MemoryStorageEngine` (`HashMap`); alternative: `BTreeStorageEngine` (`BTreeMap`)
- Optional snapshot persistence via `--dbfile` / `JANUS_DBFILE`
- Optional append-only WAL via `--wal` / `JANUS_WAL` (mutually exclusive with `--dbfile`)
- Concurrent TCP clients share one in-memory store (`Arc<Mutex<Kernel>>`) over Tokio async TCP
- Library callers can provide a per-connection protocol factory with `listen_with_protocol` or `serve_with_protocol`; the command-line server remains TCP + RESP
- An experimental, library-only HTTP/3 edge is available through `janus-http3` and `serve_with_http3`; it uses caller-supplied TLS certificates and does not add an HTTP/3 CLI mode
- Optional Cap'n Proto RPC edge (`janus-capnp-rpc`) exposes the same command/response domain over a dedicated TCP listener; enable it with Cargo `--features capnp`, then select Cap'n Proto alone or alongside RESP while both listeners share one Kernel
- Optional gRPC edge (`janus-grpc`) exposes the same command/response domain over a dedicated TCP listener; enable it with Cargo `--features grpc`, then select gRPC alone or alongside RESP while both listeners share one Kernel
- Optional REST API (`janus-rest`) maps the command surface to HTTP routes on a dedicated TCP listener; enable it with Cargo `--features rest`, then select REST alone or alongside RESP
- Optional TCP **primary → replica** wire (`janus-replication`) with `--role primary|replica`, plus in-process single-shard HA helpers (health probe, promote, config authority) — no Raft / Sentinel / cluster gossip
- Redis Cluster **client subset** at the RESP edge: composition-owned slot→endpoint map, `-MOVED` / `-ASK` redirects, `ASKING`, directed slot migration, `CLUSTER SLOTS`, stable cross-slot errors (no gossip / proxy) — see [docs/cluster-client.md](docs/cluster-client.md)
- **Transactions**: Redis-style `MULTI` / `EXEC` / `DISCARD` (command queue + commit/abort; no WATCH / ACID guarantees)
- **Metrics**: Kernel counters exposed through `INFO`
- **Tracing**: Kernel span ring buffer exposed through `TRACES`
- **Authentication**: optional `requirepass` + `AUTH <password>` with a per-connection `NOAUTH` gate
- **Authorization**: `Full` / `ReadOnly` roles selected by the password used in `AUTH`, with a per-connection `NOPERM` gate for writes

This project does **not**:

- Replace Redis or PostgreSQL
- Aim to be production-ready in early versions
- Bundle every Redis command or clustered topology on day one
- Run a multi-node cluster or consensus protocol in the default server binary
- Provide WATCH, Lua scripting, or full ACID transactions
- Export Prometheus / OpenTelemetry metrics or distributed tracing
- Provide ACLs (per-command or per-key permissions), or TLS for the default TCP/RESP listener

## Status

TCP listen with RESP `SET` / `GET` / `DEL` / `EXPIRE` / `TTL` / `SAVE` / `MULTI` / `EXEC` / `DISCARD` / `INFO` / `TRACES` / `AUTH` / `WAIT` over a pluggable in-memory store (lazy key expiry, optional snapshot file or WAL). Networking uses **Tokio** (`#[tokio::main]`, task per connection); all connections share one Kernel under a `Mutex`. The composition root injects storage via `build_storage()` — **Memory** by default; `BTreeStorageEngine` proves the plugin seam in tests. Default bind `0.0.0.0:6380`.

**Replication:** default `cargo run` stays **single-node** (no replica channel). With `--role primary --replica-peer <ADDR>` the primary connects to the replica wire, negotiates Hello/Sync, and either **partial-syncs** from a limited backlog (default 1024 records) or sends a **full-sync domain snapshot** (`export_snapshot` / `JANUSNAP` — not the operator’s local `SAVE` / `--dbfile` path), then streams Set / Delete / Expire records. After channel loss the **primary redials** (replica only accepts); partial sync is the ops default when the backlog still covers the offset. With `--role replica --replica-bind <ADDR>` a separate listener accepts that wire, imports the snapshot into empty storage, and applies catch-up records via `apply_replication_record`; `--bind` remains the RESP client listener and **rejects client writes** until promotion. During the snapshot handoff the primary holds exclusive Kernel access (writes pause for that critical section). Single-shard HA uses an external config authority plus a supervisor that detects a dead primary (TCP health timeout), promotes a replica (`REPLICAOF NO ONE` conceptually), and publishes the new endpoint — see [docs/ops-ha.md](docs/ops-ha.md). Async replication implies a loss window on failover. Stream identity uses `(replication_epoch, offset)` with a limited primary backlog; client `WAIT numreplicas timeout_ms` is an opt-in semi-sync knob (not CP) — see [docs/ops-ha.md](docs/ops-ha.md).

**Cluster client subset:** keys hash to Redis Cluster slots (CRC16 / 16384 + hash tags). Composition may restrict Kernel slot ownership and inject a `SlotEndpointMap` on the RESP protocol so remote keys return `-MOVED <slot> <host:port>` and clients can discover topology via `CLUSTER SLOTS`. During control-plane resharding, MIGRATING / IMPORTING domain states drive `-ASK` / `ASKING` at the edge (filtered slot export for key transfer). Cross-slot `MULTI`/`EXEC` returns a stable `-CROSSSLOT …` error. Default single-node owns every slot. Gossip / transparent proxy remain out of scope — see [docs/cluster-client.md](docs/cluster-client.md).

**Transactions:** `MULTI` queues subsequent commands; `EXEC` applies them in order and returns a RESP array of results; `DISCARD` aborts without applying. WATCH, nested MULTI, and distributed transactions are not supported.

**Metrics:** the Kernel tracks `total_commands`, `keyspace_hits`, and `keyspace_misses`. `INFO` returns a `# Stats` text bulk string with those counters. Prometheus, OpenTelemetry, and histograms are not supported.

**Tracing:** the Kernel keeps a fixed-capacity ring buffer of command spans (`id` + command name). `TRACES` returns a `# Traces` text bulk string with the recent sequence. OpenTelemetry, OTLP, and W3C Trace Context are not supported.

**Authentication:** the Kernel accepts an optional `requirepass` (`Kernel::with_requirepass`). When set, each TCP/RESP connection starts unauthenticated and commands other than `AUTH <password>` return `-NOAUTH Authentication required.` A valid password unlocks that connection; an invalid password returns `-ERR invalid password`. Without a configured password, the server remains open and `AUTH` returns `-ERR AUTH called without any password configured`. `AUTH` inside `MULTI` is rejected. The default `cargo run` server has no password. ACLs, multiple users, `AUTH username password`, and TLS on the default TCP/RESP listener are not supported.

**Authorization:** alongside `requirepass` (role `Full`), the Kernel accepts an optional read-only password (`Kernel::with_readonly_pass`, role `ReadOnly`). The last successful `AUTH` sets the connection role; a failed `AUTH` leaves it unchanged. `ReadOnly` connections can run reads (`GET`, `TTL`, `INFO`, `TRACES`, `WAIT`) and transaction control. Write commands (`SET`, `DEL`, `EXPIRE`, `SAVE`) return `-NOPERM this connection is read-only`; inside `MULTI`, they are neither queued nor counted in `INFO` or `TRACES`. If only a read-only password is configured, all authenticated connections use the `ReadOnly` role. The default `cargo run` server has no passwords. Named users, command categories, and TLS are not supported.

**WAIT:** after a write on a primary with replica peers, `WAIT <numreplicas> <timeout_ms>` returns how many replicas Ack'd that connection's last replicated offset (or the tip if the connection never wrote). Timeout `0` checks once. Without replicas the reply is `0`. Not allowed inside `MULTI`. This does not eliminate failover loss windows.

## Install / build

Requirements: [Rust](https://www.rust-lang.org/tools/install) (stable, edition 2021). Building with the `grpc` feature requires Rust 1.88 or newer and `protoc`; the optional Cap'n Proto RPC feature requires the `capnp` schema compiler. The default RESP build does not require either compiler.

```bash
git clone https://github.com/samuelfabel/janus.git
cd janus
cargo test --workspace
cargo build --release
```

## Workspace layout

Janus is a Cargo workspace with one crate per layer. Dependencies point downward only, so the compiler rejects an upper layer leaking into a lower one.

| Crate               | Layer                                                                                                                                         | Depends on                                                                                                                                                         |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `janus-types`       | `Command` / `Response`                                                                                                                        | —                                                                                                                                                                  |
| `janus-storage`     | `StorageEngine`, Memory / BTree engines, snapshot, WAL                                                                                        | —                                                                                                                                                                  |
| `janus-kernel`      | Kernel, roles, replication trait / records                                                                                                    | `janus-types`, `janus-storage`                                                                                                                                     |
| `janus-serializer`  | `Serializer` + RESP codec                                                                                                                     | `janus-types`                                                                                                                                                      |
| `janus-protocol`    | `Protocol` + RESP and HTTP protocol adapters                                                                                                  | `janus-types`, `janus-serializer`, `janus-kernel`, `http`                                                                                                          |
| `janus-transport`   | Tokio TCP accept loop + connection instance                                                                                                   | `janus-protocol`, `janus-serializer`, `janus-kernel`                                                                                                               |
| `janus-replication` | Replica-wire framing (records + Snapshot + Hello/Sync/Ack), backlog offsets, TCP sink, accept/bootstrap loop, HA authority / health / promote | `janus-kernel`, Tokio                                                                                                                                              |
| `janus-http3`       | Optional HTTP/3 server edge over Quinn                                                                                                        | `janus-protocol`, `h3`, `h3-quinn`, `quinn`, `rustls`, Tokio                                                                                                       |
| `janus-capnp-rpc`   | Optional Cap'n Proto RPC edge with one Janus capability per TCP connection                                                                    | `janus-protocol`, `janus-kernel`, `capnp`, `capnp-rpc`, Tokio                                                                                                      |
| `janus-grpc`        | Optional bidirectional gRPC session API using Protocol Buffers                                                                                | `janus-protocol`, `janus-kernel`, `tonic`, `prost`, Tokio                                                                                                          |
| `janus-rest`        | Optional HTTP/1.1 REST listener                                                                                                               | `janus-protocol`, `janus-kernel`, Hyper, Tokio                                                                                                                     |
| `janus` (root)      | Composition root (`src/lib.rs`) + CLI binary (`src/main.rs`)                                                                                  | `janus-transport`, `janus-replication`, `janus-http3`, optional `janus-capnp-rpc` / `janus-grpc` / `janus-rest`, `janus-protocol`, `janus-kernel`, `janus-storage` |

`janus-transport`, `janus-replication`, `janus-http3`, `janus-rest`, and the root package depend on Tokio. TCP end-to-end tests live in `tests/e2e.rs` and `tests/replica_wire_e2e.rs`; HTTP/3 loopback coverage lives in `crates/janus-http3/tests/`.

### Storage key pages

`StorageEngine::keys_page(offset, count)` returns live keys in lexicographic byte order without reading their values. Use offset `0` for the first page, then pass back `next_offset`; it is `0` when there are no more pages. Counts must be from `1` through `1000`; `DEFAULT_KEY_PAGE_COUNT` is `10`. The offset is a numeric `u64`, and pages do not provide a snapshot if keys change between calls.

```rust
use janus_storage::{MemoryStorageEngine, StorageEngine, DEFAULT_KEY_PAGE_COUNT};

let mut storage = MemoryStorageEngine::new();
storage.set(b"alpha", b"value");
let page = storage.keys_page(0, DEFAULT_KEY_PAGE_COUNT)?;
assert_eq!(page.keys, vec![b"alpha".to_vec()]);
assert_eq!(page.next_offset, 0);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The Kernel exposes the same operation through `Command::Scan { cursor, count }`. It returns `Response::Array([cursor, keys])`, where the cursor is a decimal byte string and keys are an array of opaque byte values; an empty key page is an empty inner array with cursor `0`. Invalid counts return `Response::Error`. SCAN executes immediately inside `MULTI` and leaves the transaction queue unchanged.

### Storage key pages

`StorageEngine::keys_page(offset, count)` returns live keys in lexicographic byte order without reading their values. Use offset `0` for the first page, then pass back `next_offset`; it is `0` when there are no more pages. Counts must be from `1` through `1000`; `DEFAULT_KEY_PAGE_COUNT` is `10`. The offset is a numeric `u64`, and pages do not provide a snapshot if keys change between calls.

```rust
use janus_storage::{MemoryStorageEngine, StorageEngine, DEFAULT_KEY_PAGE_COUNT};

let mut storage = MemoryStorageEngine::new();
storage.set(b"alpha", b"value");
let page = storage.keys_page(0, DEFAULT_KEY_PAGE_COUNT)?;
assert_eq!(page.keys, vec![b"alpha".to_vec()]);
assert_eq!(page.next_offset, 0);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The Kernel exposes the same operation through `Command::Scan { cursor, count }`. It returns `Response::Array([cursor, keys])`, where the cursor is a decimal byte string and keys are an array of opaque byte values; an empty key page is an empty inner array with cursor `0`. Invalid counts return `Response::Error`. SCAN executes immediately inside `MULTI` and leaves the transaction queue unchanged.

Over RESP, use `SCAN cursor` or `SCAN cursor COUNT count`. The cursor must be a decimal `u64`; COUNT defaults to `10` and accepts values from `1` through `1000`. `MATCH` and `CLUSTER SCAN` are not supported. The response is a two-element array containing the next cursor as a bulk string and the page of keys as an array of bulk strings.

The HTTP/3 endpoint is experimental and opt-in for Rust library callers. `janus-http3::bind` configures a Quinn endpoint with ALPN `h3`, TLS 1.3, and 0-RTT disabled. Pass it with a bound TCP listener to `janus::serve_with_http3` to share one Kernel between RESP and HTTP/3. The supported HTTP routes are `GET`, `PUT`, and `DELETE /keys/{key}`; values are opaque bytes and request bodies are limited to 1 MiB. The command-line server, Docker image, and Compose configuration continue to expose TCP + RESP only.

The optional Cap'n Proto edge uses the Rust `capnp-rpc` Level 1 two-party runtime. Its schema is in `crates/janus-capnp-rpc/schema/janus.capnp`; clients bootstrap a `Janus` capability and invoke `execute` with a supported command. Values and keys remain opaque bytes and all calls reach the same domain Kernel as RESP. The Cap'n Proto listener uses a separate TCP address (default `0.0.0.0:6381`) and does not add TLS.

The optional gRPC edge exposes a bidirectional `Janus.Execute` stream defined in `crates/janus-grpc/proto/janus.proto`. Each stream is one command session, so `AUTH` state belongs to that session and every command uses the same Kernel as RESP. The gRPC listener uses a separate TCP address (default `0.0.0.0:6382`). TLS is not configured by the built-in listener.

The optional REST API uses HTTP/1.1 on `0.0.0.0:6383` by default. It supports `GET`, `PUT`, and `DELETE /keys/{key}`, `GET` and `PUT /keys/{key}/ttl`, `POST /save`, `GET /info`, `GET /traces`, `POST /transactions` with `MULTI`, `EXEC`, or `DISCARD`, and `POST /auth` with the password as the body. Authentication can be sent per request as `Authorization: Bearer <password>` or retained on an HTTP keep-alive connection after `POST /auth`. Request bodies are limited to 1 MiB; TLS is not configured by the listener.

## Run the server

```bash
cargo run --release
# listens on 0.0.0.0:6380

cargo run --release -- --bind 127.0.0.1:6380
# or
JANUS_BIND=127.0.0.1:6380 cargo run --release

# optional snapshot path (SAVE writes here; process loads it on boot)
cargo run --release -- --dbfile /tmp/janus.snap
# or
JANUS_DBFILE=/tmp/janus.snap cargo run --release

# optional WAL path (mutations append here; process replays on boot)
cargo run --release -- --wal /tmp/janus.wal
# or
JANUS_WAL=/tmp/janus.wal cargo run --release

# optional Cap'n Proto RPC listener; RESP remains the default unless selected
cargo run --release --features capnp -- --protocol capnp --capnp-bind 127.0.0.1:6381

# RESP and Cap'n Proto RPC on independent TCP listeners with one Kernel
cargo run --release --features capnp -- --protocol both --bind 127.0.0.1:6380 --capnp-bind 127.0.0.1:6381

# optional gRPC listener only
cargo run --release --features grpc -- --protocol grpc --grpc-bind 127.0.0.1:6382

# RESP and gRPC over separate listeners with one Kernel
cargo run --release --features grpc -- --protocol resp+grpc --bind 127.0.0.1:6380 --grpc-bind 127.0.0.1:6382

# REST listener only
cargo run --release --features rest -- --protocol rest --rest-bind 127.0.0.1:6383

# RESP and REST on separate listeners
cargo run --release --features rest -- --protocol resp+rest --bind 127.0.0.1:6380 --rest-bind 127.0.0.1:6383

# enable all optional protocol edges on separate listeners
cargo run --release --features capnp,grpc,rest -- --protocol all

# replica wire: start the replica first (RESP + dedicated replica bind)
cargo run --release -- --role replica --bind 127.0.0.1:6380 --replica-bind 127.0.0.1:6390

# then the primary (RESP for clients; pushes frames to the replica wire)
cargo run --release -- --role primary --bind 127.0.0.1:6381 --replica-peer 127.0.0.1:6390
```

`JANUS_PROTOCOL` selects the same modes through the environment. `JANUS_CAPNP_BIND`, `JANUS_GRPC_BIND`, and `JANUS_REST_BIND` configure listener addresses. `JANUS_ROLE`, `JANUS_REPLICA_BIND`, and `JANUS_REPLICA_PEER` configure the optional replica channel. Requesting a protocol without compiling its feature exits with an error. To build a Docker image with all optional protocol edges enabled, use `docker build --build-arg JANUS_FEATURES=capnp,grpc,rest -t janus:all .`.

`--owned-slots` / `JANUS_OWNED_SLOTS` sets the locally served slot ranges. `--slot-map` / `JANUS_SLOT_MAP` advertises slot ranges to clients through RESP. Values use comma-separated slot ranges; the slot map uses `start-end=host:port`. CLI values take precedence over environment values. Omitting owned slots keeps the default full ownership. Slot map endpoints are client-visible addresses and are independent of the listener `--bind` address. Invalid ranges or endpoints fail startup before any listener binds. See [cluster client configuration](docs/cluster-client.md#runtime-configuration).

## Explorer CLI

`janus-explorer` is a read-only RESP client for inspecting a known key and server information:

```bash
cargo run --release --bin janus-explorer
# or select an endpoint explicitly
cargo run --release --bin janus-explorer -- --endpoint 127.0.0.1:6380
# or use the environment
JANUS_ENDPOINT=127.0.0.1:6380 cargo run --release --bin janus-explorer
```

At the prompt, use `get <key>`, `ttl <key>`, `info`, and `quit`. `keys` lists one page using the server's default SCAN count of 10; use `next` to fetch another page or `done` to stop. The opaque cursor stays in the client. Each page is rendered before another request, and a disconnected `keys` or `next` request reports an error without restarting from cursor zero. Page keys have one-based indexes, so `get #N` and `ttl #N` inspect a key on the latest page; double a leading `#` to read a literal key like `#12` (`get ##12`). UTF-8 values print as text; other key/value bytes print as lowercase hexadecimal with a `0x` prefix. Browsing does not write data or load the full keyspace.

## Explorer CLI

`janus-explorer` is a read-only RESP client for inspecting a known key and server information:

```bash
cargo run --release --bin janus-explorer
# or select an endpoint explicitly
cargo run --release --bin janus-explorer -- --endpoint 127.0.0.1:6380
# or use the environment
JANUS_ENDPOINT=127.0.0.1:6380 cargo run --release --bin janus-explorer
```

At the prompt, use `get <key>`, `ttl <key>`, `info`, and `quit`. `keys` lists one page using the server's default SCAN count of 10; use `next` to fetch another page or `done` to stop. The opaque cursor stays in the client. Each page is rendered before another request, and a disconnected `keys` or `next` request reports an error without restarting from cursor zero. Page keys have one-based indexes, so `get #N` and `ttl #N` inspect a key on the latest page; double a leading `#` to read a literal key like `#12` (`get ##12`). UTF-8 values print as text; other key/value bytes print as lowercase hexadecimal with a `0x` prefix. Browsing does not write data or load the full keyspace.

## Explorer CLI

`janus-explorer` is a read-only RESP client for inspecting a known key and server information:

```bash
cargo run --release --bin janus-explorer
# or select an endpoint explicitly
cargo run --release --bin janus-explorer -- --endpoint 127.0.0.1:6380
# or use the environment
JANUS_ENDPOINT=127.0.0.1:6380 cargo run --release --bin janus-explorer
```

At the prompt, use `get <key>`, `ttl <key>`, `info`, and `quit`. `keys` lists one page using the server's default SCAN count of 10; use `next` to fetch another page or `done` to stop. The opaque cursor stays in the client. Each page is rendered before another request, and a disconnected `keys` or `next` request reports an error without restarting from cursor zero. Page keys have one-based indexes, so `get #N` and `ttl #N` inspect a key on the latest page; double a leading `#` to read a literal key like `#12` (`get ##12`). UTF-8 values print as text; other key/value bytes print as lowercase hexadecimal with a `0x` prefix. Browsing does not write data or load the full keyspace.

## Explorer CLI

`janus-explorer` is a read-only RESP client for inspecting a known key and server information:

```bash
cargo run --release --bin janus-explorer
# or select an endpoint explicitly
cargo run --release --bin janus-explorer -- --endpoint 127.0.0.1:6380
# or use the environment
JANUS_ENDPOINT=127.0.0.1:6380 cargo run --release --bin janus-explorer
```

At the prompt, use `get <key>`, `ttl <key>`, `info`, and `quit`. `keys` lists one page using the server's default SCAN count of 10; use `next` to fetch another page or `done` to stop. The opaque cursor stays in the client. Each page is rendered before another request, and a disconnected `keys` or `next` request reports an error without restarting from cursor zero. Page keys have one-based indexes, so `get #N` and `ttl #N` inspect a key on the latest page; double a leading `#` to read a literal key like `#12` (`get ##12`). UTF-8 values print as text; other key/value bytes print as lowercase hexadecimal with a `0x` prefix. Browsing does not write data or load the full keyspace.

## Synchronous Rust client

The `janus-client-sync` crate is a blocking RESP2 client for `SET`, `GET`, `DELETE`, `TTL`, `INFO`, `AUTH`, and transactions. Add it to an application with `janus-client-sync = { path = "crates/janus-client-sync" }`.

```rust
use janus_client_sync::{Client, Error};

fn inspect() -> Result<(), Error> {
    let mut client = Client::connect("127.0.0.1:6380")?;
    client.auth(b"secret")?;
    client.set(b"binary\0key", b"value\0\xff")?;
    let value = client.get(b"binary\0key")?;
    let ttl_seconds = client.ttl(b"binary\0key")?;
    let info = client.info()?;
    client.multi()?;
    client.queue_set(b"binary\0key", b"next value")?;
    client.queue_get(b"binary\0key")?;
    let results = client.exec()?;
    client.multi()?;
    client.queue_set(b"temporary", b"discard this")?;
    client.discard()?;
    let deleted = client.delete(b"binary\0key")?;
    let _ = (value, ttl_seconds, info, results, deleted);
    Ok(())
}
```

This example assumes the endpoint requires the password `secret`. `auth` does not retain or log the password. Keys and values use byte slices. `set` returns `()`, `get` returns `Option<Vec<u8>>` (`None` for a missing key), `delete` returns whether the key existed, `ttl` returns seconds (`-1` for no expiry, `-2` for a missing key), and `info` returns `Vec<u8>`. After `multi`, use `queue_set`, `queue_get`, `queue_delete`, `queue_ttl`, or `queue_info`; `exec` returns ordered `Vec<RespValue>` results, and `discard` cancels the queued commands. Normal command methods reject calls while a transaction is active. `Error::Server`, `Error::Connection`, `Error::Decode`, and `Error::State` distinguish server replies, socket failures, malformed RESP, and invalid client state. Calls block without a library-level timeout. RESP lines are limited to 64 KiB, bulk responses to 64 MiB, arrays to 65,536 items, and array nesting to four levels.

## Python RESP client

The standard-library-only `janus-client` package lives in `clients/python`. Install it from a local checkout with `python -m pip install ./clients/python`.

```python
from janus_client import Client

with Client("127.0.0.1", 6380) as client:
    client.set(b"binary\0key", b"value\0\xff")
    value = client.get(b"binary\0key")
    seconds = client.ttl(b"binary\0key")
    deleted = client.delete(b"binary\0key")
```

`get` returns `None` for a missing key, `delete` returns whether a key existed, and TTL uses `-1` for no expiry and `-2` for a missing key. `RespError`, `ProtocolError`, and `SocketError` distinguish server replies, malformed RESP, and socket failures. The synchronous client has no async, pool, or cluster behavior; response lines are limited to 64 KiB and bulk replies to 64 MiB.

Quick check with any RESP client (optional), for example:

```bash
printf '*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n' | nc 127.0.0.1 6380
printf '*3\r\n$6\r\nEXPIRE\r\n$3\r\nkey\r\n$2\r\n10\r\n' | nc 127.0.0.1 6380
printf '*2\r\n$3\r\nTTL\r\n$3\r\nkey\r\n' | nc 127.0.0.1 6380
printf '*1\r\n$4\r\nSAVE\r\n' | nc 127.0.0.1 6380
printf '*1\r\n$5\r\nMULTI\r\n' | nc 127.0.0.1 6380
printf '*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n' | nc 127.0.0.1 6380
printf '*1\r\n$4\r\nEXEC\r\n' | nc 127.0.0.1 6380
printf '*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n' | nc 127.0.0.1 6380
```

Without `--dbfile` / `JANUS_DBFILE`, `SAVE` returns an error (`ERR save disabled`).
`--dbfile` and `--wal` cannot both be set (`ERR conflicting persistence`).

Automated coverage lives in `cargo test --workspace` (Tokio TCP e2e harness in `tests/e2e.rs` on an ephemeral port, including EXPIRE/TTL, SAVE/restore, WAL recovery, multi-client shared-store concurrency, MULTI/EXEC/DISCARD transactions, the AUTH / requirepass gate, read-only roles with `NOPERM`, the in-process primary→replica harness, `tests/replica_wire_e2e.rs` for the TCP replica channel including full-sync bootstrap, TTL, and invalid-snapshot refusal, `tests/replica_partial_sync_e2e.rs` for backlog partial sync / epoch fallback, and `tests/failover_e2e.rs` for kill → detect → promote → write on the new primary). HTTP/3 coverage uses a local test certificate and verifies multiple requests on one QUIC connection, the request body limit, and shared state across HTTP/3 and RESP.

## Docker

Multi-stage image (Rust builder → Debian slim runtime, non-root user). `cargo run` / the image entrypoint use the same Tokio server binary.

Default listen address (when the server binary binds): `0.0.0.0:6380` via `JANUS_BIND` or `--bind` (avoids clashing with Redis on `6379`).

```bash
docker build -t janus:local .
docker run --rm -p 6380:6380 janus:local
```

Override the listen address when the binary supports it:

```bash
docker run --rm -p 6380:6380 -e JANUS_BIND=0.0.0.0:6380 janus:local
# or
docker run --rm -p 7000:7000 janus:local --bind 0.0.0.0:7000
```

Compose:

```bash
docker compose up --build
```

Single-node Compose remains the default. To run a primary and a read-only replica, use the opt-in HA file:

```bash
docker compose -f compose.ha.yaml up --build -d
python3 scripts/smoke-compose-ha.py
docker compose -f compose.ha.yaml down
```

The primary RESP listener is published on port `6380`; the replica RESP read path is published on `6382`. The replica wire stays on the Compose network at `replica:6381`. The smoke script writes to the primary and waits until the value is readable from the replica. To change the host ports, set `JANUS_HA_PRIMARY_PORT` and `JANUS_HA_REPLICA_PORT`. Compose does not promote a replica automatically; failover remains an operator or supervisor action described in [single-shard HA operations](docs/ops-ha.md).

For a static two-shard deployment, use compose.cluster.yaml and run python3 scripts/smoke-compose-cluster.py. Shard A is published on 16380 and shard B on 16381. See [distributed Compose deployments](docs/ops-distributed.md) for the ports, environment variables, startup steps, and topology limits.

## Website

Public landing page (English): source in [`site/`](site/), published via GitHub Pages.

```bash
cd site
npm install
npm run build
```

## Documentation

- [Architecture](docs/architecture.md)
- [Cluster client subset](docs/cluster-client.md)
- [Single-shard HA ops](docs/ops-ha.md)
- [Distributed Compose deployments](docs/ops-distributed.md)
- [Vision](docs/vision.md)
- [Roadmap](docs/roadmap.md)
- [Glossary](docs/glossary.md)
- [Engineering principles](docs/engineering.md)
- [ADRs](docs/adr/)

## Development

```bash
cargo test --workspace
cargo check --workspace --all-targets
```

Optional local git hooks (rejects tool co-author trailers in commit messages):

```bash
./scripts/install-git-hooks.sh
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). This project follows the [Code of Conduct](CODE_OF_CONDUCT.md).

## Security

Please report vulnerabilities privately — see [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
