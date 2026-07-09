# Gofka

[![CI](https://github.com/prashanth8983/Gofka/actions/workflows/go.yml/badge.svg)](https://github.com/prashanth8983/Gofka/actions/workflows/go.yml)

A distributed message broker in Go, inspired by Kafka but simpler to run — and
[measurably faster at producing](#performance) on the same hardware.

**Status:** `1.0.0-rc1` — production-grade code (replication, transactions,
security, crash recovery, [extensive tests](#performance)), pre-production
operational maturity: it has not yet accumulated real-world mileage. See
[CHANGELOG.md](CHANGELOG.md).

```
┌──────────────────────────────────────────────────────────────────────┐
│                           GOFKA CLUSTER                              │
│                                                                      │
│   ┌─────────────┐     ┌─────────────┐     ┌─────────────┐           │
│   │   Broker    │     │   Broker    │     │   Broker    │           │
│   │ ┌─────────┐ │     │ ┌─────────┐ │     │ ┌─────────┐ │           │
│   │ │ Raft    │◄┼────►│ │ Raft    │◄┼────►│ │ Raft    │ │           │
│   │ │(metadata│ │     │ │(metadata│ │     │ │(metadata│ │           │
│   │ └─────────┘ │     │ └─────────┘ │     │ └─────────┘ │           │
│   │  [P1,P3]    │◄───►│  [P2,P1]    │◄───►│  [P3,P2]    │           │
│   └─────────────┘     └─────────────┘     └─────────────┘           │
│          ▲                   ▲                   ▲                   │
└──────────┼───────────────────┼───────────────────┼───────────────────┘
           │                   │                   │
    ┌──────┴──────┐     ┌──────┴──────┐     ┌──────┴──────┐
    │  Producer   │     │  Consumer   │     │  Consumer   │
    └─────────────┘     │   Group     │     │   Group     │
                        └─────────────┘     └─────────────┘
```

Every broker embeds the Raft-based controller — there is a single binary,
`gofka-broker`. The Raft leader acts as the cluster controller.

## What it does

- **No ZooKeeper** - Uses built-in Raft for metadata (like Kafka KRaft); data replication is fetch-based between brokers, Raft carries metadata only
- **Batch-native storage** - A producer batch is stored as ONE log record spanning N offsets (one lock acquisition, one write, one index entry per batch); Kafka-protocol batches are persisted **verbatim** — the broker stamps the base offset into the 8 bytes the v2 batch CRC deliberately excludes, so produces need no re-encode and fetches are served as the exact bytes the producer sent (original CRCs, original compression)
- **Crash-safe storage** - Recovery scan on startup truncates torn writes, rebuilds indexes, and resumes offsets; configurable fsync policy; size/time-based retention or per-key log compaction (keyed records, tombstones), per-topic config (`retention.ms`, `cleanup.policy`, `segment.bytes`, ...)
- **Real replication semantics** - Per-replica progress tracking, high-watermark = min(ISR log end offsets) with crash-safe HW checkpoints, `acks=all` blocks until the ISR has the record, leader-epoch fencing of stale leaders, precise epoch-based divergence truncation (OffsetForLeaderEpoch), automatic leader re-election when a broker dies
- **Idempotent producer** - Producer ID + per-partition sequence numbers; retries never duplicate
- **Consumer groups** - Cooperative sticky rebalancing (survivors keep their partitions; movement-minimal, balance within 1), replicated committed offsets in an internal compacted topic, coordinator routing via FindCoordinator with transparent proxying, static membership, heartbeat-based eviction; consumers only ever read committed (below-HW) records
- **Security** - TLS (client + inter-broker gRPC, optional mTLS), SASL/PLAIN and SCRAM-SHA-256 authentication with per-user ACLs (`produce`/`consume`/`admin` per topic pattern), per-principal produce/fetch byte-rate quotas
- **Monitoring** - Prometheus metrics (consumer lag, under-replicated partitions, high-watermarks, Raft state) + liveness/readiness checks with real disk usage
- **Transactions (scoped)** - A transaction coordinator on an internal compacted `__gofka_txn` topic, producer epochs with zombie fencing, commit/abort control records, last-stable-offset tracking and `read_committed` consumption — enough for exactly-once consume-transform-produce, with documented simplifications vs Kafka ([docs/transactions.md](docs/transactions.md))
- **Kafka client compatibility (scoped)** - An optional Kafka wire-protocol listener (`--kafka.addr`) lets real Kafka clients (franz-go, librdkafka/kcat) produce and consume via direct partition assignment: Produce v3–7, Fetch v4–6, ListOffsets v1–2, Metadata v1–4, ApiVersions v0–2, InitProducerId v0–1; requests are pipelined per connection with in-order responses; no Kafka-protocol consumer groups or transactions ([docs/kafka-compat.md](docs/kafka-compat.md))
- **Compression** - gzip and snappy codecs on the native client (per-message, size-gated); Kafka-protocol batches keep whatever codec the producer used, end to end, without server-side recompression
- **Tiered storage** - Per-topic opt-in (`remote.storage.enable`) offload of closed segments to a remote tier (filesystem-backed reference implementation; the `RemoteStorage` interface fits object stores), local disk bounded by `local.retention.ms`/`local.retention.bytes`, old reads served transparently from the remote tier
- **Rack awareness + follower fetch** - `--rack` tags each broker with a failure domain; topic placement spreads each partition's replicas across racks, and consumers with `ClientRack`/`PreferClosestReplica` fetch from a same-rack in-sync follower, KIP-392 style (follower reads are capped at the follower's own high watermark)
- **Streams & Connect (scoped)** - In-repo stream-processing DSL (`pkg/streams`: Filter/Map/SelectKey/Branch/Aggregate into changelog-backed tables) and a single-process connector runtime (`pkg/connect`: file source/sink shipped), both at-least-once ([docs/streams-connect.md](docs/streams-connect.md))

## Quick Start

### Single node

```bash
# Build (produces build/gofka-broker; override the version with VERSION=x.y.z)
git clone https://github.com/prashanth8983/gofka.git
cd gofka && make build

./build/gofka-broker --version
# gofka-broker 1.0.0-rc1

# Start a single-node cluster (the broker embeds the controller)
./build/gofka-broker --node.id=b1 --addr=:9092 --log.dir=/tmp/gofka/logs --raft.dir=/tmp/gofka/raft --bootstrap
```

Then produce and consume:

```bash
go run ./examples/simple-producer -broker localhost:9092 -topic orders -message 'hello'
go run ./examples/simple-consumer -broker localhost:9092 -topic orders -group demo
```

### Three nodes (Docker Compose)

```bash
docker compose -f deploy/docker-compose.yml up -d --build
go run ./examples/simple-producer -broker localhost:9092 -topic orders -message 'hello'
```

See [deploy/README.md](deploy/README.md) for the cluster layout, smoke tests
and a failover demo.

### Three nodes (manually, one host)

The first broker bootstraps; the others join via the first broker's **Raft**
address (`--peers` takes Raft addresses):

```bash
./build/gofka-broker --node.id=b1 --addr=127.0.0.1:9092 --raft.addr=127.0.0.1:19092 \
    --log.dir=/tmp/gofka/b1/logs --raft.dir=/tmp/gofka/b1/raft --bootstrap
./build/gofka-broker --node.id=b2 --addr=127.0.0.1:9093 --raft.addr=127.0.0.1:19093 \
    --log.dir=/tmp/gofka/b2/logs --raft.dir=/tmp/gofka/b2/raft --peers=127.0.0.1:19092
./build/gofka-broker --node.id=b3 --addr=127.0.0.1:9094 --raft.addr=127.0.0.1:19094 \
    --log.dir=/tmp/gofka/b3/logs --raft.dir=/tmp/gofka/b3/raft --peers=127.0.0.1:19092
```

### Admin

Topic deletion and partition reassignment are routed through the controller
(Raft leader) so every broker observes the same metadata change; sending the
request to any broker works.

- **DeleteTopic** — removes the topic from cluster metadata and deletes the
  serving broker's partition logs from disk. Deleting a non-existent topic is
  a no-op, and the internal offsets topic cannot be deleted. Other brokers
  clean their local logs up lazily. Committed consumer offsets for the topic
  are left in the (compacted) internal offsets topic.
  From Go: `client.NewClusterClient(addr, timeout).DeleteTopic("orders")`.
- **ReassignPartition** (gRPC) — replaces a partition's replica set. The
  current leader is kept if it remains a member; otherwise the first new
  replica takes over with a bumped leader epoch (fencing the old leader), and
  the ISR is intersected with the new replica set. New followers catch up via
  the normal replication loop. Note: replicas removed from the set keep their
  on-disk logs until cleaned up manually.

## Kafka client compatibility

`--kafka.addr=:9095` opens a second listener speaking a scoped subset of the
Apache Kafka wire protocol, so existing Kafka clients can produce/consume
without the Gofka client library. Cap the client's protocol version and use
direct partition assignment (the bridge does not implement Kafka-protocol
consumer groups — Gofka groups live on the native protocol):

```go
cl, err := kgo.NewClient(
    kgo.SeedBrokers("localhost:9095"),
    kgo.MaxVersions(kversion.V2_3_0()), // bridge speaks non-flexible versions only
    kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
        "orders": {0: kgo.NewOffset().At(0)},
    }),
)
```

Limitations in one line: no Kafka-protocol consumer groups or transactions, no
flexible (tagged-field) request versions, no zstd; record headers are dropped
and timestamps come back as `-1`. Full version matrix and details in
[docs/kafka-compat.md](docs/kafka-compat.md).

## Transactions

Gofka ships a scoped transaction implementation: `InitProducerId` epochs with
zombie fencing, a replicated coordinator state machine on the internal
compacted `__gofka_txn` topic, commit/abort control records, last-stable-offset
tracking and `read_committed` consumption — enough for exactly-once
consume-transform-produce pipelines on the native protocol. The model, the EOS
pattern and the honest list of simplifications vs Kafka are in
[docs/transactions.md](docs/transactions.md).

## Python Client

```bash
pip install gofka-python
```

```python
from gofka import Producer, Consumer

# Send
async with Producer("localhost:9092") as p:
    await p.send("orders", b'{"id": 123}')

# Receive
async with Consumer("localhost:9092", "my-group", ["orders"]) as c:
    async for msg in c:
        print(msg.value)
        await c.commit()
```

## How it works

```
Producer                          Broker                         Consumer
   │                                │                                │
   │─── send("topic", msg) ────────►│                                │
   │                                │── replicate to ISR ──►│        │
   │                                │◄── ack ──────────────│        │
   │◄── ack ────────────────────────│                                │
   │                                │                                │
   │                                │◄── poll("topic") ─────────────│
   │                                │─── messages ─────────────────►│
   │                                │◄── commit(offset) ────────────│
```

## Project Structure

```
gofka/
├── cmd/
│   ├── gofka-broker/      # The broker binary (embeds the Raft controller)
│   ├── gofka-loadgen/     # Kafka-protocol load generator (benchmarks Gofka AND Kafka)
│   └── gofka-passwd/      # Generates --sasl.users file entries
├── api/                   # Protobuf definitions (native protocol)
├── pkg/
│   ├── broker/            # Core broker logic, replication, coordinator, txn coordinator
│   ├── client/            # Go client (producer, consumer, admin)
│   ├── compression/       # gzip / snappy codecs
│   ├── connect/           # Connector runtime (file source/sink shipped)
│   ├── crc/               # Checksums
│   ├── kafkabridge/       # Kafka wire-protocol bridge (--kafka.addr)
│   ├── kraft/             # Raft consensus
│   ├── log/               # Segment storage, batch envelopes, compaction, recovery, tiering
│   ├── logger/            # Structured logging (zap)
│   ├── metadata/          # Replicated cluster metadata store
│   ├── metrics/           # Prometheus metrics
│   ├── network/           # Wire protocol server
│   ├── security/          # TLS, SASL (PLAIN / SCRAM-SHA-256), ACLs
│   └── streams/           # Stream-processing DSL (Filter/Map/Aggregate/Table)
├── test/
│   ├── bench/             # End-to-end network benchmarks
│   └── integration/       # Multi-broker in-process integration tests
├── deploy/                # Docker Compose cluster
├── docs/                  # operations, transactions, kafka-compat, streams-connect
├── Dockerfile             # Multi-stage broker image
└── examples/
    ├── simple-producer/
    └── simple-consumer/
```

## Config

| Flag | Default | What it does |
|------|---------|--------------|
| `--node.id` | `gofka-1` | Unique node name |
| `--addr` | `:9092` | Client listen address; the **string is also what gets advertised** in cluster metadata, so use a host clients can resolve (e.g. `127.0.0.1:9092`) |
| `--log.dir` | `/tmp/gofka/logs` | Where messages are stored |
| `--raft.addr` | `:19092` | Raft listen address (convention: client port + 10000) |
| `--raft.dir` | `/tmp/gofka/raft` | Raft state directory |
| `--peers` | | Comma-separated **Raft** addresses of existing brokers to join through |
| `--bootstrap` | `false` | Bootstrap a new cluster (first broker only; wipes existing Raft state on start) |
| `--log.level` | `info` | `debug`, `info`, `warn`, `error` |
| `--log.encoding` | `console` | `console` or `json` |
| `--min.insync.replicas` | `1` | Min ISR size for `acks=all` produces |
| `--default.replication.factor` | `1` | Replication factor for auto-created topics |
| `--rack` | | Broker rack / failure domain; enables rack-aware replica placement and follower fetch |
| `--kafka.addr` | | Kafka wire-protocol listener address (e.g. `:9095`); empty = disabled |
| `--remote.storage.dir` | | Directory backing the tiered-storage remote tier; empty = disabled |
| `--tls.cert` / `--tls.key` | | Enable TLS on client + gRPC listeners |
| `--tls.ca` | | CA bundle for verifying peers (inter-broker and, with mTLS, clients) |
| `--tls.client.auth` | `false` | Require client certificates (mTLS) |
| `--sasl.users` | | Users JSON file; enables SASL (PLAIN/SCRAM-SHA-256) + ACLs |
| `--quota.produce.bytes` / `--quota.fetch.bytes` | `0` | Per-principal byte-rate quotas per second (0 = unlimited) |
| `--version` | | Print version and exit |

**Port convention** — only the client port is configured; the rest are derived
from it:

| Listener | Port | Example (`--addr=:9092`) |
|----------|------|--------------------------|
| Client protocol | `--addr` port | 9092 |
| gRPC (inter-broker, replication, admin) | client + 1000 | 10092 |
| Metrics / health HTTP | client + 2000 | 11092 |
| Raft | client + 10000 (`--raft.addr`) | 19092 |

## Security

### TLS

Pass `--tls.cert`/`--tls.key` to enable TLS on the client and gRPC listeners,
and `--tls.ca` so brokers can verify each other:

```bash
./build/gofka-broker --node.id=b1 --addr=broker1.example.com:9092 \
    --tls.cert=/etc/gofka/broker1.pem --tls.key=/etc/gofka/broker1-key.pem \
    --tls.ca=/etc/gofka/ca.pem ...
```

Certificate requirements (inter-broker connections do **real hostname
verification** against `--tls.ca`; there is no `InsecureSkipVerify` escape
hatch):

- All brokers must share a CA root: every broker's certificate must chain to
  the bundle in `--tls.ca`, and the same CA bundle is distributed to clients.
- Each broker certificate must carry **SANs for every name the broker is
  reached by** — the hosts in `--addr`, `--raft.addr`, anything other brokers
  use to dial it (gRPC connections reuse the same names with derived ports),
  and the names clients connect to. Add IP SANs (e.g. `127.0.0.1`) if anyone
  dials by IP.
- With `--tls.client.auth` (mTLS), brokers authenticate to each other with
  their own certificates, so broker certificates need **both** `serverAuth`
  and `clientAuth` extended key usages.

Go clients build a `*tls.Config` from PEM files with
`client.TLSFromFiles(caFile, certFile, keyFile)` (cert/key only needed for
mTLS); the examples expose this as `-tls.ca`, `-tls.cert`, `-tls.key` flags.

### SASL authentication + ACLs

`--sasl.users=/etc/gofka/users.json` enables authentication: every connection
must complete a `SaslAuthenticate` exchange (PLAIN or SCRAM-SHA-256) before
any other request is accepted, and each request is checked against the user's
ACLs (`operation:topic-pattern`; operations are `produce`, `consume`, `admin`;
patterns support exact names, `prefix*`, and `*`; `*:*` grants everything).

Generate entries with `gofka-passwd` (reads the password from stdin):

```bash
# PLAIN + SCRAM-SHA-256 credentials with ACLs
echo -n 's3cret' | go run ./cmd/gofka-passwd -mechanism both -acls 'produce:orders,consume:*' alice

# SCRAM only, custom iteration count
echo -n 'pw' | go run ./cmd/gofka-passwd -mechanism scram-sha256 -iterations 8192 bob
```

Paste the printed fragments into one JSON object:

```json
{
  "alice": {"password_sha256": "<hex sha-256>", "acls": ["produce:orders", "consume:*"]},
  "bob": {"scram_sha256": {"salt": "<b64>", "stored_key": "<b64>", "server_key": "<b64>", "iterations": 4096}, "acls": ["consume:*"]},
  "admin": {"password_sha256": "<hex sha-256>", "acls": ["*:*"]}
}
```

A user may carry `password_sha256` (for PLAIN), `scram_sha256` (for
SCRAM-SHA-256), or both.

**Always combine SASL/PLAIN with TLS** — PLAIN sends the password on the
wire; without TLS anyone on the path can read it. SCRAM-SHA-256 never
transmits the password, but TLS is still strongly recommended.

### Go client

```go
sec := &client.SecurityConfig{
    Mechanism: "SCRAM-SHA-256", // or "PLAIN", or "" for no auth
    Username:  "alice",
    Password:  "s3cret",
}
sec.TLS, _ = client.TLSFromFiles("/etc/gofka/ca.pem", "", "")

cc := client.NewClusterClientWithSecurity("broker1.example.com:9092", 30*time.Second, sec)
defer cc.Close()
producer := client.NewProducer(cc, &client.ProducerConfig{Acks: -1})
```

The producer's and consumer's direct partition-leader connections inherit the
cluster client's security config. The examples accept the same settings as
flags: `-tls.ca`, `-tls.cert`, `-tls.key`, `-sasl.mechanism`,
`-sasl.username`, `-sasl.password`.

### Python client

The Python client supports TLS and SASL/**PLAIN only** (no SCRAM), so use it
**always with TLS**:

```python
from gofka import Producer

producer = Producer(
    brokers="broker1.example.com:9092",
    ca_file="/etc/gofka/ca.pem",   # TLS — required in practice with PLAIN
    # cert_file=..., key_file=...,  # mTLS
    username="alice",
    password="s3cret",
    sasl_mechanism="PLAIN",
)
```

A pre-built `ssl.SSLContext` can be passed as `ssl_context=...` instead of
the `ca_file`/`cert_file`/`key_file`/`verify_hostname` convenience kwargs.

### Quotas

`--quota.produce.bytes` and `--quota.fetch.bytes` cap each principal's
produce/fetch byte rate per second (token bucket; `0` disables). The
principal is the SASL username when authentication is enabled.

## Monitoring

The metrics/health HTTP server listens on **client port + 2000** (so 11092
for the default `--addr=:9092`):

```bash
curl localhost:11092/metrics       # Prometheus
curl localhost:11092/health        # Overall health (JSON; 503 when unhealthy)
curl localhost:11092/health/live   # Liveness
curl localhost:11092/health/ready  # Readiness (503 until healthy)
```

Key metrics: `gofka_under_replicated_partition`, `gofka_consumer_lag`,
`gofka_partition_high_watermark`, `gofka_broker_up`, `gofka_raft_state`. See
[docs/operations.md](docs/operations.md) for alerting guidance, failover
timings and backup procedures.

## Performance

Head-to-head against Apache Kafka 3.8, both brokers in Docker on the same
8-CPU Linux VM, single broker, single partition, `acks=1`, driven by the
**same franz-go client** with identical batching (Gofka via its Kafka bridge,
protocol versions capped to 2.3 for both; uncapped Kafka is ~10% faster than
capped):

### Produce throughput

| Message size | Gofka | Kafka 3.8 | |
|---|---|---|---|
| 100 B | **3.50M msgs/s** (334 MB/s) | 1.84M msgs/s | Gofka 1.9× |
| 1 KB | **1.04M msgs/s** (1.0 GB/s) | 387K msgs/s | Gofka 2.7× |
| 10 KB | **217K msgs/s** (2.1 GB/s) | 79K msgs/s | Gofka 2.7× |

### Produce latency (synchronous, one in flight, 5,000 samples, 1 KB)

| | p50 | p99 | worst |
|---|---|---|---|
| Gofka | **120 µs** | **950 µs** | 7 ms |
| Kafka 3.8 | 210 µs | 3.2 ms | 205 ms |

### Consume & other dimensions

| Test | Gofka | Kafka 3.8 |
|---|---|---|
| Consume, 1 consumer (1 KB) | 2.00M msgs/s | **2.34M msgs/s** |
| Consume, 3 consumers fan-out | 2.43M msgs/s | **3.91M msgs/s** |
| 16-partition produce (warm) | **1.39M msgs/s** | 746K msgs/s |
| 30 s sustained produce + tail consume | **1.06M msgs/s** | 893K msgs/s |

Honest caveats: this is the single-broker, unreplicated, loopback
configuration — the one that flatters a lean produce path. Kafka's remaining
consume lead is `sendfile` (kernel zero-copy). Replicated multi-tenant
behavior at scale is where Kafka's fifteen years of tuning would push back,
and those configurations are not yet measured.

Reproduce with the included load generator (drives both systems with one
client):

```bash
go build -o build/gofka-loadgen ./cmd/gofka-loadgen
./build/gofka-loadgen -brokers=localhost:9095 -cap-versions -topic=bench \
    -msgs=200000 -size=1024 -acks=1          # throughput + consume-back
./build/gofka-loadgen -mode=latency ...       # sync RTT percentiles
# other modes: fanout, mixed, partitions, compressed
```

Micro-benchmarks live next to the code (`go test -bench . ./pkg/...` — 25
benchmarks across storage, broker, client and bridge) and `test/bench/`
holds the end-to-end suite. CI runs build + vet + unit, race-detector, and
the multi-broker integration suite on every push
([.github/workflows/go.yml](.github/workflows/go.yml)).

## vs Kafka

| | Gofka | Kafka |
|---|---|---|
| Min nodes | 1 | 3+ |
| Dependencies | None | ZooKeeper (or KRaft) |
| Config | Minimal | Lots |
| Written in | Go | Java |
| Produce throughput (same client/host) | **1.9–2.7× faster** | — |
| Produce p99 latency (unloaded) | **950 µs** | 3.2 ms |
| Consume throughput | 83–86% of Kafka | **ahead** (sendfile) |
| Battle-tested in production | No | **15+ years** |

## Known Limitations & Future Work

- **Transactions are scoped, not Kafka-complete** — producer id == the
  transactional id, the data path trusts the client to register partitions
  before producing, leader failover loses a partition's open-transaction
  state (its LSO snaps to the HW), and commit/abort markers are not
  ISR-waited. See [docs/transactions.md](docs/transactions.md) for the full
  list.
- **Kafka bridge is produce/consume only** — no Kafka-protocol consumer
  groups or transactions, no flexible request versions, no zstd; headers are
  dropped and timestamps are returned as `-1`; producer ids are accepted but
  **not deduplicated** (idempotence is enforced on the native protocol only)
  ([docs/kafka-compat.md](docs/kafka-compat.md)).
- **macOS fsync caveat** — with per-message fsync, darwin's `F_FULLFSYNC`
  costs ~13 ms per flush and stalls the whole device; the default interval
  flush policy avoids this, and Linux is unaffected. Benchmark on Linux.
- **Group membership is coordinator-local** — committed offsets are replicated
  via the internal compacted offsets topic and survive failover; live group
  membership is rebuilt by clients re-joining after a coordinator change.
- **Reassignment does not migrate data away** — replicas removed from a
  partition's set keep their on-disk logs until cleaned up manually.
- **Streams/Connect are deliberately small** — no windowing, joins or
  repartition topics; single-process Connect workers
  ([docs/streams-connect.md](docs/streams-connect.md)).
- **Offsets-partition cache on re-promotion** — a broker demoted and later
  re-promoted as coordinator for the same offsets partition serves from its
  earlier cache without replaying records replicated in between.

## License

MIT
