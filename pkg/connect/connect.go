// Package connect is a minimal connector runtime for Gofka, loosely
// modeled on Kafka Connect. A Worker hosts source connectors (external
// system -> topic) and sink connectors (topic -> external system).
//
// Offset/position handling:
//
//   - Source positions: after each successfully produced batch the worker
//     writes the connector's Position() to the "__gofka_connect_offsets"
//     topic, keyed by connector name (key embedded in the record value,
//     since Gofka's wire protocol carries no message keys). On Start the
//     worker replays that topic (last write per connector wins) and calls
//     Restore on each registered source. If a produce fails mid-batch the
//     connector is rewound to its last stored position, so delivery is
//     at-least-once (duplicates possible, no loss).
//   - Sink offsets ride the normal consumer-group commit: a batch's offsets
//     are committed only after Put AND Flush succeed, so sinks are also
//     at-least-once and resume from the committed group offset on restart.
//
// Limitations vs Kafka Connect (deliberate scope): single-process workers
// (no distributed rebalancing of connector tasks), no converters/SMTs, no
// REST API, no dead-letter queues, and the offsets topic is a plain topic —
// CreateTopic exposes no cleanup.policy=compact knob yet, so it grows until
// broker-side compaction config lands (replay still yields last-write-wins).
package connect

import (
	"context"
	"encoding/binary"
)

// SourceRecord is a record a source connector wants published.
type SourceRecord struct {
	Topic string
	Key   []byte // used for partition routing only (keys are not persisted)
	Value []byte
}

// SourceConnector pulls records from an external system.
type SourceConnector interface {
	// Name identifies the connector; positions are stored under it.
	Name() string
	// Poll returns the next batch of records (possibly empty).
	Poll(ctx context.Context) ([]SourceRecord, error)
	// Position returns an opaque resume token covering everything Poll has
	// returned so far.
	Position() []byte
	// Restore rewinds the connector to a previously stored position.
	Restore(position []byte) error
	Close() error
}

// SinkRecord is a consumed record handed to a sink connector (mirrors the
// client consumer's Record).
type SinkRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Value     []byte
}

// SinkConnector pushes consumed records into an external system.
type SinkConnector interface {
	Name() string
	// Put buffers or writes a batch of records.
	Put(ctx context.Context, records []SinkRecord) error
	// Flush makes everything Put so far durable. The worker calls it before
	// committing the batch's offsets.
	Flush(ctx context.Context) error
	Close() error
}

// encodeKV frames key+value into one byte slice (4-byte big-endian key
// length, key, value); used because Gofka records carry no key field.
func encodeKV(key, value []byte) []byte {
	out := make([]byte, 4+len(key)+len(value))
	binary.BigEndian.PutUint32(out, uint32(len(key)))
	copy(out[4:], key)
	copy(out[4+len(key):], value)
	return out
}

// decodeKV reverses encodeKV.
func decodeKV(b []byte) (key, value []byte, ok bool) {
	if len(b) < 4 {
		return nil, nil, false
	}
	klen := int(binary.BigEndian.Uint32(b))
	if klen < 0 || 4+klen > len(b) {
		return nil, nil, false
	}
	return b[4 : 4+klen], b[4+klen:], true
}
