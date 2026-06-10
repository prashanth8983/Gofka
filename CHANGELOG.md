# Changelog

All notable changes to Gofka will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Transactions / exactly-once foundations: transaction coordinator state machine replicated on the internal compacted `__gofka_txn` topic, `InitProducerId`/`AddPartitionsToTxn`/`EndTxn`/`TxnOffsetCommit` RPCs (Request/Response oneof fields 16–19), producer-epoch zombie fencing, commit/abort control records (attrs bit `0x08`), per-partition last-stable-offset tracking with `txn-state.json` sidecars, `read_committed` consumption (`ConsumeRequest.isolation_level`, `ConsumeResponse.last_stable_offset`), janitor-driven timeout aborts; documented simplifications vs Kafka in `docs/transactions.md`
- Kafka wire-protocol bridge (`--kafka.addr`, `pkg/kafkabridge`): real Kafka clients produce/consume via direct partition assignment — Produce v3–7, Fetch v4–6, ListOffsets v1–2, Metadata v1–4, ApiVersions v0–2 with KIP-511 fallback, InitProducerId v0–1; gzip/snappy/lz4 produce decompression; no Kafka-protocol groups, transactions, flexible versions or zstd
- Tiered storage (`--remote.storage.dir`, `pkg/log/tiered.go`): per-topic opt-in (`remote.storage.enable`, `local.retention.ms`, `local.retention.bytes`), closed segments uploaded to a `RemoteStorage` tier (filesystem reference implementation with crash-safe sidecar-last uploads), local retention reclaims uploaded segments, total retention prunes the remote tier, reads below the local base offset served from an LRU-bounded fetch cache; compacted topics excluded
- Rack-aware replica placement (`--rack`): multi-rack clusters interleave replica assignment rack-by-rack so consecutive replicas land on different racks; follower fetch (KIP-392 style) via consumer `ClientRack` + `PreferClosestReplica`, capped at the follower's own high watermark
- Streams runtime (`pkg/streams`): topology builder (Stream/Filter/Map/SelectKey/Branch/To/ForEach/Aggregate), changelog-backed in-memory tables with replay restore, at-least-once processing with configurable error handling
- Connect runtime (`pkg/connect`): single-process worker hosting source/sink connectors, source positions persisted to `__gofka_connect_offsets` (last-write-wins replay + `Restore`), sink offsets via consumer-group commits after `Put`+`Flush`; file source/sink connectors included
- Go client: keyed produce (`Producer.ProduceWithKey`, key-hash partition routing) and `CreateTopicWithConfig` (per-topic configs at creation, e.g. `cleanup.policy`, `remote.storage.enable`)
- Test dependency: `github.com/twmb/franz-go` (+ `kmsg`, `kversion`) for end-to-end Kafka-bridge tests with a real Kafka client (used in tests only)

## [1.0.0-rc1] - 2026-06-10

First release-candidate of the production-grade rewrite. **Breaking: the
on-disk log format changed** (keyed record envelopes with embedded offsets);
brokers refuse to open pre-1.0 data directories.

### Added
- Crash recovery: startup scan truncates torn writes, rebuilds indexes, resumes offsets; configurable fsync policy
- True replication semantics: per-replica progress, HW = min(ISR LEOs) with crash-safe HW checkpoints, blocking `acks=all`, leader-epoch fencing, KIP-101-style divergence truncation (`OffsetForLeaderEpoch`), automatic partition-leader failover
- Idempotent producer (producer ID + per-partition sequences, broker-side dedup)
- Keyed records and per-key log compaction with tombstones; size/time retention; per-topic configs (`retention.ms`, `cleanup.policy`, `segment.bytes`, `min.insync.replicas`, `max.message.bytes`)
- Replicated consumer offsets in an internal compacted topic; group coordinator routing (`FindCoordinator`) with transparent inter-broker proxying
- Cooperative sticky rebalancing (movement-minimal, balance within 1) with incremental client-side assignment application
- Security: TLS (client, inter-broker, optional mTLS), SASL/PLAIN and SCRAM-SHA-256, per-user ACLs, per-principal produce/fetch byte-rate quotas
- Admin APIs: DeleteTopic, ReassignPartition
- Long-poll fetch (`max_wait_ms`)
- Observability: consumer lag, under-replicated partitions, HW gauges, real Raft health and disk usage
- Multi-broker integration test suite (cluster formation, RF=3 replication, leader failover with zero loss, coordinator failover, epoch fencing); Go CI workflows

### Changed
- Message data no longer flows through Raft (metadata only); partition replication is fetch-based between brokers
- Topic creation is Raft-replicated with round-robin replica placement

### Removed
- Stub `pkg/streams` and `pkg/connect` packages
- In-memory message store in cluster metadata


## [0.3.0] - 2025-11-19

### Added
- CRC32 data integrity validation for all messages
- Prometheus metrics exposure (40+ metrics)
- Structured logging with Zap
- Health check endpoints (/health, /health/live, /health/ready)
- Metrics server on port 8080
- Comprehensive monitoring and observability

### Changed
- Enhanced broker with production monitoring capabilities
- Improved error handling and logging throughout

## [0.2.0] - 2025-11-15

### Added
- Consumer group coordinator with sticky assignments
- Offset manager with leader epoch tracking
- Message compression (gzip, snappy, lz4)
- Message headers support
- Metadata persistence for consumer groups
- Static group membership
- Python client v0.2.0 with async support

### Changed
- Improved replication with ISR tracking
- Enhanced binary protocol efficiency

## [0.1.0] - 2025-11-01

### Added
- Core broker implementation with KRaft consensus
- Binary protocol for client communication
- Basic replication with leader-follower model
- Python client library
- Consumer groups with partition assignment
- Offset management
- Segment-based log storage


