# Deploying Gofka with Docker Compose

This directory contains a 3-broker cluster definition. broker1 bootstraps the
Raft cluster; broker2 and broker3 join it via `--peers=127.0.0.1:19092`
(`--peers` takes **Raft** addresses — the joiner derives the peer's gRPC port
from them: gRPC = raft − 10000 + 1000).

## Why all brokers share one network namespace

The current Raft transport (`pkg/kraft/consensus.go`) binds **and advertises**
`127.0.0.1:<port>` no matter what host you pass in `--raft.addr`, so Raft
traffic only works over loopback. The compose file therefore runs broker2 and
broker3 with `network_mode: "service:broker1"` — all three brokers share one
network namespace with disjoint port ranges, exactly like the in-process
integration test harness (`test/integration/harness.go`). Each broker still
has its own `/data` volume.

If the Raft transport ever learns to advertise a real hostname, this file can
move to the conventional one-network-per-service layout
(`--peers=broker1:19092`, `--addr=broker1:9092`).

## Port map

| Broker  | Client | gRPC (+1000) | Metrics (+2000) | Raft (+10000) |
|---------|--------|--------------|-----------------|---------------|
| broker1 | 9092   | 10092        | 11092           | 19092         |
| broker2 | 9093   | 10093        | 11093           | 19093         |
| broker3 | 9094   | 10094        | 11094           | 19094         |

The client and metrics ports are published to the docker host, so
`localhost:9092` (or 9093/9094) works from outside, and the advertised broker
addresses (`127.0.0.1:909x`) returned in metadata resolve correctly from the
host too.

## Bring-up

```bash
cd deploy
docker compose up -d --build

# Wait for all three to report healthy
docker compose ps

# Cluster formed? Each broker exposes Raft metrics:
curl -s localhost:11092/metrics | grep gofka_raft_peers
# gofka_raft_peers{...} 3
```

## Smoke test (produce / consume)

From the repository root, using the Go examples:

```bash
# Produce one message
go run ./examples/simple-producer -broker localhost:9092 -topic orders -message 'hello from compose'

# Consume it back (Ctrl-C to stop)
go run ./examples/simple-consumer -broker localhost:9092 -topic orders -group smoke
```

Or with the Python client (`pip install gofka-python`):

```python
import asyncio
from gofka import Producer

async def main():
    async with Producer("localhost:9092") as p:
        await p.send("orders", b"hello from compose")

asyncio.run(main())
```

## Health and metrics

```bash
curl localhost:11092/health        # overall health (JSON)
curl localhost:11092/health/ready  # readiness (503 until healthy)
curl localhost:11092/metrics       # Prometheus metrics
```

## Failover demo

```bash
docker compose stop broker3
# Within ~9s (broker session timeout) the controller moves broker3's
# partition leaderships; gofka_under_replicated_partition goes to 1 for
# affected partitions.
docker compose start broker3
# broker3 catches up via the replication loop and rejoins the ISR.
```

Note: `docker compose stop broker1` also takes down the shared network
namespace (broker2/3 keep running but lose their published ports until
broker1 returns). For leader-failover experiments prefer stopping broker2 or
broker3.

## Persistence

Each broker stores message logs under `/data/logs` and Raft state under
`/data/raft` on its own named volume (`broker1-data`, `broker2-data`,
`broker3-data`). `docker compose down` keeps the data; add `-v` to wipe it.

**Caveat — `--bootstrap` wipes Raft state on every start** (by design, see
`Broker.Start`). That is what you want on first bring-up, but a broker1
*restart* with `--bootstrap` still present re-forms a fresh single-node
cluster and discards replicated metadata. After the cluster has formed once,
remove `- --bootstrap` from broker1's `command:` (and optionally add
`- --peers=127.0.0.1:19093`) before restarting it; with existing Raft state
on its volume it resumes as a normal cluster member.

## Optional: Kafka bridge and tiered storage

Both features are flag-driven and off by default; enable them by adding
flags to a broker's `command:` list.

**Kafka wire-protocol bridge** — add a `--kafka.addr` flag and publish the
port (each broker needs its own port in the shared namespace):

```yaml
  broker1:
    command:
      # ... existing flags ...
      - --kafka.addr=:9095
    ports:
      # ... existing ports ...
      - "9095:9095"
```

Then any Kafka client can talk to `localhost:9095` (direct partition
assignment, protocol capped at Kafka 2.3 — see
[../docs/kafka-compat.md](../docs/kafka-compat.md)):

```bash
echo 'hello' | kcat -b localhost:9095 -t orders -P
kcat -b localhost:9095 -t orders -p 0 -o beginning -C
```

**Tiered storage** — point `--remote.storage.dir` at a directory on the
broker's volume (or a separate mount standing in for the remote tier):

```yaml
  broker1:
    command:
      # ... existing flags ...
      - --remote.storage.dir=/data/remote
```

Then create topics with `remote.storage.enable=true` (plus
`local.retention.ms`/`local.retention.bytes` to bound local disk). Lifecycle
and on-disk layout are described in
[../docs/operations.md](../docs/operations.md#tiered-storage). Note the
remote dir holds real data once segments tier out — keep it on a volume,
not tmpfs.

## Multi-host clusters

`--raft.addr` accepts an explicit `host:port` (e.g. `--raft.addr=broker1:19092`),
which is advertised to peers while binding all interfaces — so conventional
one-container-per-host layouts work. The compose file in this directory uses a
shared network namespace instead so that the advertised client addresses
(`127.0.0.1:909x`) are reachable from the host without extra DNS setup; for
multi-host deployments give each broker resolvable hostnames in `--addr` and
`--raft.addr` and make sure clients can resolve the advertised `--addr`.
