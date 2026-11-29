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
| **FULL** | Epoch mismatch, missing/invalid offset, or backlog miss (evicted) | Domain snapshot bootstrap, then catch-up records |

The replica Acks applied offsets on the wire so the primary can track peer
progress (used later by client `WAIT`). This framing is **not** Redis
`PSYNC` / `REPLCONF`.

On promotion the new primary **increments `replication_epoch`**, resets
offset to 0, and starts a fresh backlog. Peers that still announce the old
epoch must full-sync — never partial-sync blindly against the new primary.

## Rejoining a former primary

A returning (old) primary must **not** resume writes automatically. Keep it
out of service or start it as a **replica** (`accepts_writes = false`). Prefer
partial sync when the new primary’s backlog still covers the peer offset;
otherwise full-sync via the domain snapshot bootstrap path.

## Loss window

Replication is asynchronous. Writes acknowledged on the old primary that had
not yet reached the replica can be lost across failover. Client `WAIT`
semi-sync is a later knob and does not make the system strongly consistent.

## Out of scope

- Raft / Paxos / embedded etcd
- Redis Cluster gossip (`PFAIL` / `FAIL`)
- Redis Sentinel protocol compatibility
- Automatic rebalance / gossip-driven failover (see [cluster-client.md](cluster-client.md)
  for `-MOVED`, `-ASK` / `ASKING`, and directed slot migration at the RESP edge)
- TLS between nodes
- Mandatory separate control-plane process (in-process supervisor or harness is enough)
