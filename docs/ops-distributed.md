# Distributed Docker Compose deployments

Janus provides three Compose topologies. The default remains a single-node
server; the other files are opt-in.

| File | Services | Host RESP ports | Relevant settings |
|------|----------|-----------------|-------------------|
| compose.yaml | One single-node server | 6380 | JANUS_BIND, JANUS_PROTOCOL, JANUS_REST_BIND |
| compose.ha.yaml | One primary and one read-only replica | Primary 6380, replica read path 6382 | JANUS_HA_PRIMARY_PORT, JANUS_HA_REPLICA_PORT; replica wire stays internal at replica:6381 |
| compose.cluster.yaml | Two static primary shards | Shard A 16380, shard B 16381 | JANUS_CLUSTER_SHARD_A_PORT, JANUS_CLUSTER_SHARD_B_PORT, JANUS_OWNED_SLOTS, JANUS_SLOT_MAP |

## Multi-shard topology

compose.cluster.yaml assigns slots 0-8191 to shard A and 8192-16383 to
shard B. Both services receive the same JANUS_SLOT_MAP, with host-visible
loopback endpoints so a client running beside Compose can follow redirects.
The services publish their RESP listeners on distinct host ports.

Start the topology, run the smoke, and stop the services:

    docker compose -f compose.cluster.yaml up --build -d
    python3 scripts/smoke-compose-cluster.py
    docker compose -f compose.cluster.yaml down

The smoke checks CLUSTER SLOTS on both shards, writes and reads a key owned by
shard A, confirms that shard A returns -MOVED for a shard B key, then writes
and reads that key on shard B. It chooses keys whose Redis CRC16 slots fall in
the configured ranges.

When changing the published ports, set JANUS_CLUSTER_SHARD_A_PORT and
JANUS_CLUSTER_SHARD_B_PORT for Compose and pass the same values to
--shard-a-port and --shard-b-port in the smoke command. The advertised
JANUS_SLOT_MAP is built from those host ports.

## High availability

compose.ha.yaml runs one primary and one read-only replica. It is separate
from the multi-shard topology. The replica wire is internal to the Compose
network, and failover remains an operator or supervisor action. See
single-shard HA operations in ops-ha.md for replication and promotion behavior.

## Scope

The Compose examples provide static slot ownership and host-visible RESP
endpoints. They do not include Kubernetes or Helm, cluster gossip,
automatic rebalance, or live resharding. See cluster client behavior in
cluster-client.md for CLUSTER SLOTS, -MOVED, -ASK, and slot configuration.
