# Changelog

All notable changes to Gofka will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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


