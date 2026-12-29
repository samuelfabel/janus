# Single-shard HA operations

Janus can run one writable primary and one (or more) read-only replicas on a
dedicated TCP replica wire. Failover for this topology is **ops-driven**: a
small control-plane supervisor detects a dead primary, promotes a replica, and
publishes the new client endpoint. There is no Raft, etcd, Redis Sentinel wire
protocol, or cluster bus gossip between data nodes.

## Roles

| Role | Client RESP | Replica wire |
|------|-------------|--------------|
| Primary | Accepts writes | Pushes snapshot + records to `--replica-peer` |
| Replica | Rejects writes (`READONLY …`) | Accepts wire on `--replica-bind`, applies snapshot/records |
| After promote | Former replica accepts writes | Stops applying the old primary’s stream |

The Kernel stays membership-blind: write acceptance is a composition flag
(`accepts_writes`). Replica-wire apply bypasses that flag so catch-up still works.

## Compose deployment

The default `compose.yaml` starts a single-node server. `compose.ha.yaml` is an
opt-in deployment with one primary and one read-only replica:

```bash
docker compose -f compose.ha.yaml up --build -d
python3 scripts/smoke-compose-ha.py
docker compose -f compose.ha.yaml down
```

The primary RESP endpoint is published on host port `6380`; the replica RESP
read path is published on `6382`. The primary connects to `replica:6381` on the
Compose network, where the replica wire listens. The wire port is not published
to the host. `JANUS_HA_PRIMARY_PORT` and `JANUS_HA_REPLICA_PORT` override the
published RESP ports.

The smoke script writes one value to the primary and polls the replica until
that value is readable. Replication is asynchronous, so the read may take a
short time to appear. The replica rejects client writes. Compose does not
perform promotion or automatic failover; use the existing operator or
supervisor flow described above.

## Config authority

The authority lives **outside** the Kernel. It publishes the current primary
RESP endpoint for clients and operators:

- In-process: `ConfigAuthority::in_memory()`
- On disk: `ConfigAuthority::file(path)` — one line, the endpoint string

After promotion the authority is updated; clients/ops re-point to the new
endpoint. Data nodes do not elect a leader among themselves.

## Failover sequence

1. Start replica (`--role replica`), then primary (`--role primary`).
2. Seed the authority with the primary’s RESP bind address.
3. Supervisor probes the primary endpoint with a TCP connect timeout.
4. When the primary stays unreachable for a configured `dead_after` window,
   call `promote_replica` / `promote_ha_replica`:
   - stop applying the remote stream
   - set `accepts_writes = true` on the chosen replica
   - publish the replica’s RESP address as the new primary
5. Point clients at the authority’s endpoint.

Library entry points: `janus::serve_replica_ha`, `janus::promote_ha_replica`,
`janus_replication::{detect_and_promote, FailoverConfig, ConfigAuthority}`.

## Partial sync (backlog + offset)

Stream identity is `(replication_epoch, offset)`. The primary keeps a limited
in-memory backlog of `ReplicationRecord` values (default **1024** records;
oldest entries are dropped when full). Offsets are monotonic `u64` values
starting at 1 within the current epoch. The initial primary epoch is **1**.

On (re)connect the replica sends a Hello frame with its last applied
`(epoch, offset)`. The primary replies Sync:

| Decision | When | What happens |
|----------|------|----------------|
| **PARTIAL** | Same epoch and every needed offset still in the backlog | Primary streams only records with `offset > last_applied` (no snapshot) |
| **FULL** | Epoch mismatch, missing/invalid offset, backlog miss (evicted), or empty replica | Domain snapshot bootstrap, then catch-up records |

The replica Acks applied offsets on the wire so the primary can track peer
progress (used by client `WAIT`). This framing is **not** Redis `PSYNC` /
`REPLCONF`.

### Who redials

The **primary** dials `--replica-peer` and **redials** after channel EOF / write
error (limited exponential backoff). The replica only **accepts** on
`--replica-bind`; it does not dial the primary. In-process
`(replication_epoch, last_applied)` on the replica is enough for partial
reconnect; this milestone does **not** persist offset to disk — a replica
process restart without local state Hello's as empty and takes FULL sync.

### When partial vs full (ops)

| Situation | Sync |
|-----------|------|
| Channel drop; replica process still up; offset still in primary backlog; same epoch | **PARTIAL** (default ops path) |
| Backlog too small / offset evicted while disconnected | **FULL** |
| Replica process restarted with no retained offset | **FULL** |
| Failover promoted another node (`replication_epoch` bump) | **FULL** for peers still on the old epoch |
| Single-node (no `--replica-*`) | No replica wire; `WAIT` → 0 |

On promotion the new primary **increments `replication_epoch`**, resets
offset to 0, and starts a fresh backlog. Peers that still announce the old
epoch must full-sync — never partial-sync blindly against the new primary.

## Rejoining a former primary

A returning (old) primary must **not** resume writes automatically. Keep it
out of service or start it as a **replica** (`accepts_writes = false`). Prefer
partial sync when the new primary’s backlog still covers the peer offset;
otherwise full-sync via the domain snapshot bootstrap path.

## Client `WAIT` (semi-sync)

RESP `WAIT <numreplicas> <timeout_ms>` (case-insensitive) blocks **only that
client connection** until at least `numreplicas` replica peers have Ack'd an
offset ≥ the connection's last write that emitted replication (or the primary
tip when the connection has not written yet), or until the timeout. The reply
is a RESP Integer: how many peers met the threshold (capped at the request).
`timeout_ms == 0` is a single non-blocking check. With no remote sink / no
progress handle, `WAIT` returns `0`.

`WAIT` inside `MULTI` is rejected (`ERR WAIT inside MULTI is not allowed`) and
is not queued. Full and ReadOnly connections may call `WAIT` (it does not
mutate keys).

This is an **opt-in durability knob**, not consensus: failover can still lose
async writes that never Ack'd. Janus does not implement every Redis `WAIT`
edge case (client pause, etc.).

## Loss window

Replication is asynchronous. Writes acknowledged on the old primary that had
not yet reached the replica can be lost across failover. Client `WAIT`
improves the chance a replica saw the write before promote, but does **not**
make the system strongly consistent (CP).

## Out of scope

- Raft / Paxos / embedded etcd
- Redis Cluster gossip (`PFAIL` / `FAIL`)
- Redis Sentinel protocol compatibility
- Automatic rebalance / gossip-driven failover (see [cluster-client.md](cluster-client.md)
  for `-MOVED`, `-ASK` / `ASKING`, and directed slot migration at the RESP edge)
- TLS between nodes
- Mandatory separate control-plane process (in-process supervisor or harness is enough)
