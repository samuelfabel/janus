# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Replica channel reconnect: primary redials `--replica-peer` with limited backoff after EOF/write error; PARTIAL sync is the default when the backlog still covers the peer offset, FULL only on miss / epoch bump / empty replica; docs table in `docs/ops-ha.md`; e2e in `tests/replica_reconnect_e2e.rs`
- Client `WAIT` semi-sync: domain `Wait` + RESP decode, Kernel `ReplicationProgress` injection, per-connection last-write offset at the RESP edge (mutex released while polling), Integer reply capped at `numreplicas`; rejected inside MULTI; docs in `docs/ops-ha.md`; e2e in `tests/wait_semi_sync_e2e.rs` (not CP / not full Redis WAIT)
- Replica partial sync: limited primary backlog (default 1024 records) with monotonic `(replication_epoch, offset)`, Hello/Sync/Ack wire frames, PARTIAL delta vs FULL snapshot handshake, epoch bump on promote; docs in `docs/ops-ha.md`; e2e in `tests/replica_partial_sync_e2e.rs` (not Redis `PSYNC`)
- Operable slot resharding: Kernel MIGRATING / IMPORTING states, filtered slot export/import, RESP `-ASK` / `ASKING`, post-migration `-MOVED` via updatable `SlotEndpointMap` + `AskEndpointMap`; docs in `docs/cluster-client.md`; e2e in `tests/cluster_ask_e2e.rs` (no gossip / proxy / auto-rebalance)
- Redis Cluster client subset at the RESP edge: composition-owned `SlotEndpointMap`, `-MOVED <slot> <endpoint>` rewrite of domain ownership misses, stable `-CROSSSLOT …` encoding, `CLUSTER SLOTS` discovery; docs in `docs/cluster-client.md`; e2e in `tests/cluster_moved_e2e.rs` (no gossip / proxy)
- Domain slot map: Redis-compatible `key → slot` (CRC16 / 16384 + hash tags), Kernel `SlotOwnership` (default all slots), stable `ERR slot not owned` and `CROSSSLOT …` without host:port; unit tests in `janus-kernel` (no RESP `-MOVED` / cluster gossip)
- Single-shard HA control plane: TCP health probe, in-process promote (`accepts_writes` + stop stream apply), `ConfigAuthority` (memory/file) publishing the current primary endpoint; ops guide in `docs/ops-ha.md`; e2e in `tests/failover_e2e.rs` (no Raft / Sentinel / gossip)
- Kernel composition flag `accepts_writes` (replicas reject client writes with `READONLY …`; replica-wire apply bypasses the gate); `serve_replica_ha` / `promote_ha_replica` in the composition root
- Replica full sync / bootstrap: primary sends a domain `JANUSNAP` Snapshot frame on connect (`Kernel::bootstrap_replica`), then streams records; replica imports only after a successful decode (invalid/truncated snapshots abort without partial state); distinct from local `SAVE` / `--dbfile`; e2e coverage in `tests/replica_wire_e2e.rs`
- `janus-replication` crate with length-prefixed replica-wire framing, `TcpReplicationSink`, and a Tokio replica accept loop; composition root `--role primary|replica`, `--replica-bind`, `--replica-peer` (and `JANUS_*` env) keep the single-node default when unset; TCP e2e in `tests/replica_wire_e2e.rs`
- Optional `janus-rest` HTTP/1.1 listener (`--features rest`) for key, TTL, persistence, transaction, metrics, tracing, and authentication routes on a dedicated TCP address
- Optional `janus-grpc` edge with a bidirectional `Janus.Execute` session for the existing command surface; enable with `--features grpc` (Rust 1.88+) and select `grpc` or `resp+grpc` on dedicated TCP listeners sharing the same Kernel
- Optional `janus-capnp-rpc` edge with a Cap'n Proto RPC `Janus.execute` capability for the existing command surface; enable with `--features capnp` and select `--protocol capnp` or `both` on separate TCP listeners while sharing the same Kernel
- Experimental `janus-http3` library crate using Quinn and `h3`, with caller-supplied TLS 1.3 certificates, `h3` ALPN, disabled 0-RTT, a 1 MiB request body limit, and GET/PUT/DELETE key routes; `serve_with_http3` shares the Kernel with TCP/RESP while the CLI remains unchanged
- Library APIs `listen_with_protocol` and `serve_with_protocol` accept a protocol factory per TCP connection; existing entry points and the command-line server keep RESP as the default
- Tokio TCP e2e coverage for read-only authorization (read-only connection reads, writes get `NOPERM` and are not queued in `MULTI`; two connections with different roles on one server) and README authorization notes
- Per-connection role in the RESP protocol instance: a read-only connection gets `-NOPERM this connection is read-only` for write commands, which never reach the Kernel (not queued inside `MULTI`, not counted in metrics or traces); the last successful `AUTH` sets the role
- Kernel optional read-only password (`with_readonly_pass`), `Role` (`Full` / `ReadOnly`) resolved by `role_for`, and `is_write` command classification (`SET` / `DEL` / `EXPIRE` / `SAVE`); `AUTH` accepts either password
- Per-connection `NOAUTH` gate in the RESP protocol instance when a requirepass is set, with TCP e2e coverage for blocked commands, invalid passwords, and successful authentication
- RESP decode for `AUTH <password>` (arity 2; `AUTH username password` rejected as invalid arity) with fixtures; Auth responses encode as `+OK` / `-ERR …`
- Kernel optional `requirepass` (`with_requirepass`, `auth_required`) and `Command::Auth` with stable errors (invalid password, no password configured, rejected inside MULTI)
- TCP e2e coverage for `TRACES` spans after SET/GET
- RESP decode for `TRACES` (arity 1) with fixtures; Traces response encodes as bulk string
- Kernel trace ring buffer (capacity 64) and `Command::Traces` text payload (`Response::Value`)
- TCP e2e coverage for `INFO` counters after SET/GET hit/miss
- RESP decode for `INFO` (arity 1) with fixtures; Info response encodes as bulk string
- Kernel metrics (`total_commands`, `keyspace_hits`, `keyspace_misses`) and `Command::Info` text payload (`Response::Value`)
- TCP e2e coverage for `MULTI` / `EXEC` / `DISCARD`
- RESP decode for `MULTI` / `EXEC` / `DISCARD` (arity 1) with fixtures for Queued / Array encode
- Kernel `MULTI` / `EXEC` / `DISCARD` transaction queue with `Response::Queued` and `Response::Array` (RESP encode for exhaustiveness; decode in F9-02)
- In-process primary→replica replication harness and README Phase 10 notes (single-node default; no Raft/cluster)
- Kernel optional `ReplicationSink` (`with_replica` / `from_boxed_with_replica`), post-mutation replicate, `apply_replication_record` for replicas, and `ERR replication failed` (no local rollback)
- `ReplicationRecord` and `ReplicationSink` (with `FakeReplicationSink` tests) for primary-to-replica replication
- Composition-root `build_storage()` (default Memory) and Kernel `from_boxed*` injectors; README modular storage notes
- `BTreeStorageEngine` (`BTreeMap` plugin) with contract tests and Kernel smoke behind `Box<dyn StorageEngine>`
- `StorageEngine` trait and `MemoryStorageEngine` with unit tests for get/set/delete
- Public landing page under `site/` with GitHub Pages workflow
- Multi-stage `Dockerfile`, `.dockerignore`, and `compose.yaml`
- TCP listener with `--bind` / `JANUS_BIND` (default `0.0.0.0:6380`)
- RESP codec path for SET / GET / DEL wired through kernel + memory storage
- Open-source community health files (Contributing, Code of Conduct, Security, Support)
- Conventional Commits / branch guidelines
- GitHub Actions CI (`cargo test`)
- Git hooks to reject tool co-author trailers in commit messages

### Changed

- Cargo workspace (`crates/*`) with shared package metadata; `Command` / `Response` moved to the `janus-types` crate and storage engines, snapshots and WAL to the `janus-storage` crate (no behavior change); CI runs `cargo test --workspace` and the Docker build copies `crates/`
- Kernel and replication moved to the `janus-kernel` crate, the RESP serializer (with its framing helpers) to `janus-serializer` and the protocol instance to `janus-protocol`; none of them depends on tokio, and the root package keeps only the TCP transport and the binary (no behavior change)
- TCP transport moved to the `janus-transport` crate (`accept_loop` receives a composed `Arc<Mutex<Kernel>>` and never sees storage); the root package becomes the composition root (`src/lib.rs`: `build_storage`, `build_kernel`, `listen`, `serve`) with `src/main.rs` limited to CLI / environment; TCP e2e tests moved to `tests/e2e.rs`; README workspace layout, architecture crate map and CONTRIBUTING `--workspace` commands (no behavior change)
- Kernel stores `Box<dyn StorageEngine>` (type-erased storage plugin); `FakeClock` clones share time for tests behind dyn
- TCP transport: growable per-connection buffer, compact-by-offset, write failure closes connection; e2e SET/GET/DEL, multi-message, and fragmented-frame tests
- In-memory storage supports per-key TTL with lazy expire (`expire_at` / `ttl`); `get` takes `&mut self`
- Kernel `Expire` / `Ttl` commands and `Response::Integer` (Redis-style -2/-1/seconds)
- RESP decode for `EXPIRE` / `TTL` fixtures; encode `Response::Integer`
- TCP e2e for `EXPIRE` / `TTL` (before/after deadline) and README command surface
- In-memory snapshot codec (`JANUSNAP`) with `export_snapshot` / `import_snapshot` (TTL as remaining seconds)
- Kernel `Save` with file snapshot store (`--dbfile` / `JANUS_DBFILE`), boot load, and `Response::Error`
- RESP decode for `SAVE` (arity 1, case-insensitive)
- TCP e2e for `SAVE` / restore via boot load and README `--dbfile` surface
- Append-only `JANUSWAL` codec with `WalWriter` (fsync per record) and replay into `StorageEngine`
- Kernel WAL append after successful Set/Delete/Expire, `--wal` / `JANUS_WAL` boot replay, and conflict with `--dbfile`
- TCP e2e for WAL recovery (no SAVE) and README `--wal` / `JANUS_WAL` surface
- Shared `Arc<Mutex<Kernel>>` via `lock_kernel` (poison → `into_inner`) with multi-thread Kernel tests
- Protocol `RespProtocol::shared` uses `lock_kernel` (decode/encode outside the mutex) with multi-thread fixtures
- TCP e2e for concurrent clients on a shared store and README concurrency notes
- Async `TcpInstance` on Tokio (`tokio::spawn`, no `std::thread`) with fragment/EOF unit tests
- Async accept loop + `#[tokio::main]` entry (production path without `std::net` / `block_on`)
- Tokio-native TCP e2e harness and README async runtime notes
- Protocol Instance `execute` returns `Result<usize, ProtocolError>` with STREAM-PROCESSING S1–S7 tests
- Kernel domain types: `Response::Deleted` and Command/Response docs; tests use `MemoryStorageEngine`
- Clarified `StorageEngine` / `MemoryStorageEngine` contract and storage unit tests
- Cargo edition set to `2021` for stable toolchain compatibility
- README expanded with build, docs, and contribution links

### Fixed

- Empty `LICENSE` replaced with full MIT text
