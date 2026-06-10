// Package streams is a lightweight stream-processing library for Gofka,
// loosely modeled on Kafka Streams. A Builder describes a topology of
// source topics, stateless transforms (Filter/Map/SelectKey/Branch),
// terminal sinks (To/ForEach) and keyed aggregations (Aggregate -> Table);
// Build produces an App that runs each source topic in a consumer group and
// processes records with at-least-once semantics.
//
// Delivery semantics:
//
//   - Per-partition in-order processing: each source topic is consumed by a
//     single goroutine, and the client fetches one partition per batch, so
//     records of a partition are always processed in offset order.
//   - At-least-once: a source offset is committed only AFTER every
//     downstream effect of the record (sink produce, changelog produce,
//     ForEach) has succeeded. A crash between produce and commit replays
//     the record on restart. Exactly-once will arrive when client-side
//     transactions land in pkg/client.
//   - Errors: a processing error is passed to the configured ErrorHandler.
//     Stop (the default) halts the app without committing the failing
//     record's offset, so a restart resumes at exactly that record;
//     Continue skips the record (its offset IS committed).
//   - Graceful shutdown: Close drains the in-flight batch, commits the
//     offsets of fully-processed records, then tears down clients.
//
// Known limitations vs Kafka Streams (deliberate, documented scope):
// no windowing, no joins, no repartition topics (re-keying via SelectKey
// changes routing of downstream produces but does not physically shuffle
// data), and single-process tasks (no distributed task assignment beyond
// what the consumer group protocol provides).
package streams

import "encoding/binary"

// Record is a single message flowing through a topology. Key is empty for
// records coming straight from a source topic — Gofka's consume path does
// not expose message keys — and is filled by SelectKey (re-keying) steps.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
}

// Mapper transforms a record (value and/or key). Returning an error routes
// the record to the app's ErrorHandler.
type Mapper func(Record) (Record, error)

// Filter decides whether a record continues downstream.
type Filter func(Record) bool

// ForEach is a terminal per-record action. Returning an error routes the
// record to the app's ErrorHandler.
type ForEach func(Record) error

// Decision is an ErrorHandler's verdict for a failed record.
type Decision int

const (
	// Stop halts the app; the failing record's offset is NOT committed, so
	// a restart resumes at that record. This is the default.
	Stop Decision = iota
	// Continue skips the failing record and commits its offset.
	Continue
)

// ErrorHandler decides what to do when processing a record fails.
type ErrorHandler func(Record, error) Decision

// encodeKV frames a key and value into a single byte slice
// (4-byte big-endian key length, key, value). Gofka's produce/consume wire
// protocol does not carry message keys, so keyed changelog entries embed
// the key inside the record value with this framing.
func encodeKV(key, value []byte) []byte {
	out := make([]byte, 4+len(key)+len(value))
	binary.BigEndian.PutUint32(out, uint32(len(key)))
	copy(out[4:], key)
	copy(out[4+len(key):], value)
	return out
}

// decodeKV reverses encodeKV. ok is false for malformed frames.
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
