package log

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// Record envelope format, stored INSIDE the existing [4-byte BE length][payload]
// segment framing:
//
//	payload = [magic 1B = 0x47][attrs 1B][offset 8B BE]
//	          [keyLen 4B BE, 0xFFFFFFFF = nil key][key][value]
//
// attrs bit layout: bits 0-2 = compression codec of the value
// (0=none, 1=gzip, 2=snappy, 3=lz4); bit 3 = control record (transaction
// commit/abort marker, never surfaced to consumers); bit 4 = batch record
// (see below); bits 5-7 reserved (must be 0).
//
// BATCH records reuse the same envelope frame with two field reinterpretations:
// the embedded offset (8B) is the BASE offset of the batch, and the keyLen
// field (4B) carries the RECORD COUNT (>= 1; batch envelopes are never keyed
// at the envelope level). The value is an opaque batch payload that the log
// layer never interprets — callers store either Gofka-framed records or raw
// Kafka wire batches. A batch occupies the logical offsets
// [base, base+count).
//
// Embedding the offset in the record makes the log position-independent:
// compaction can remove records (leaving offset holes) and recovery can derive
// the next offset from the last record rather than from the record count.
const (
	// RecordMagic is the first byte of every record envelope.
	RecordMagic byte = 0x47

	// recordHeaderLen = magic(1) + attrs(1) + offset(8) + keyLen(4).
	recordHeaderLen = 14

	// nilKeyLen is the keyLen sentinel for a nil key.
	nilKeyLen uint32 = 0xFFFFFFFF
)

// Compression codecs stored in bits 0-2 of the record attrs byte. The codec
// describes how the record VALUE is compressed; keys are never compressed.
const (
	// CodecNone means the value is stored uncompressed.
	CodecNone byte = 0
	// CodecGzip means the value is gzip-compressed.
	CodecGzip byte = 1
	// CodecSnappy means the value is snappy-compressed.
	CodecSnappy byte = 2
	// CodecLZ4 means the value is LZ4-compressed.
	CodecLZ4 byte = 3

	// codecMask selects the compression codec bits (0-2) of attrs.
	codecMask byte = 0x07

	// controlMask selects the control-record bit (3) of attrs. A control
	// record is broker-internal (e.g. a transaction commit/abort marker) and
	// is never surfaced to consumers; its value carries broker metadata
	// rather than application data.
	controlMask byte = 0x08

	// batchMask selects the batch-record bit (4) of attrs. A batch record's
	// embedded offset is the batch BASE offset, its keyLen field is the
	// record COUNT, and its value is an opaque batch payload. The batch
	// spans logical offsets [base, base+count).
	batchMask byte = 0x10
)

// IsBatch reports whether the attrs byte marks a batch record. Batch
// envelopes must be decoded with DecodeBatchHeader, never DecodeRecord;
// callers should check IsBatch (via PeekAttrs) before decoding.
func IsBatch(attrs byte) bool {
	return attrs&batchMask != 0
}

// AttrsWithBatch returns attrs with the batch-record bit (4) set, preserving
// the remaining bits.
func AttrsWithBatch(attrs byte) byte {
	return attrs | batchMask
}

// IsControl reports whether the attrs byte marks a control record
// (transaction commit/abort marker). Control records are internal to the
// broker and must be skipped when serving consumers.
func IsControl(attrs byte) bool {
	return attrs&controlMask != 0
}

// AttrsWithControl returns attrs with the control-record bit (3) set,
// preserving the remaining bits.
func AttrsWithControl(attrs byte) byte {
	return attrs | controlMask
}

// CodecFromAttrs extracts the compression codec (bits 0-2) from an attrs byte.
func CodecFromAttrs(attrs byte) byte {
	return attrs & codecMask
}

// AttrsWithCodec returns attrs with the compression codec bits (0-2) set to
// codec, preserving the remaining (reserved) bits.
func AttrsWithCodec(attrs, codec byte) byte {
	return (attrs &^ codecMask) | (codec & codecMask)
}

// ErrOffsetCompacted is returned when a requested offset existed once but has
// been removed by log compaction. Callers should skip forward to the next
// available offset.
var ErrOffsetCompacted = errors.New("offset has been compacted away")

// ErrInvalidRecord is returned when bytes do not form a valid record envelope.
var ErrInvalidRecord = errors.New("invalid record envelope")

// ErrBatchEnvelope is returned by DecodeRecord/DecodeRecordWithAttrs when the
// envelope is a batch record (attrs bit 4 set). Callers must check IsBatch
// (via PeekAttrs) first and decode batches with DecodeBatchHeader.
var ErrBatchEnvelope = errors.New("envelope is a batch record; use DecodeBatchHeader")

// ErrInsideBatch is returned by single-record reads (Read/ReadRecord) when
// the requested offset is covered by a batch envelope. The log layer does not
// explode batches; use ReadEnvelopesFrom/ReadBatch, which return the whole
// containing batch envelope, and slice logically at the caller.
var ErrInsideBatch = errors.New("offset is covered by a batch envelope; use ReadEnvelopesFrom")

// ErrIncompatibleFormat is returned when a segment file holds complete
// records written by a pre-envelope (v0) version of Gofka. The broker
// refuses to open such logs rather than silently discarding the data.
var ErrIncompatibleFormat = errors.New("incompatible log format")

// EncodeRecord builds a record envelope for the given offset, key and value
// with a zero attrs byte (no compression). A nil key is encoded distinctly
// from an empty key.
func EncodeRecord(offset int64, key, value []byte) []byte {
	return EncodeRecordWithAttrs(offset, key, value, 0)
}

// EncodeRecordWithAttrs builds a record envelope with an explicit attrs byte
// (bits 0-2 carry the value's compression codec; see CodecNone et al.).
func EncodeRecordWithAttrs(offset int64, key, value []byte, attrs byte) []byte {
	buf := make([]byte, recordHeaderLen+len(key)+len(value))
	buf[0] = RecordMagic
	buf[1] = attrs
	binary.BigEndian.PutUint64(buf[2:10], uint64(offset))
	if key == nil {
		binary.BigEndian.PutUint32(buf[10:14], nilKeyLen)
	} else {
		binary.BigEndian.PutUint32(buf[10:14], uint32(len(key)))
	}
	copy(buf[recordHeaderLen:], key)
	copy(buf[recordHeaderLen+len(key):], value)
	return buf
}

// DecodeRecord parses a record envelope, returning the embedded offset, key
// and value (the attrs byte is discarded). The returned slices alias the
// input buffer. A nil key is returned as nil; an empty key as a zero-length
// non-nil slice.
func DecodeRecord(envelope []byte) (offset int64, key, value []byte, err error) {
	offset, _, key, value, err = DecodeRecordWithAttrs(envelope)
	return offset, key, value, err
}

// DecodeRecordWithAttrs parses a record envelope, returning the embedded
// offset, the attrs byte (bits 0-2 carry the value's compression codec), key
// and value. The returned slices alias the input buffer.
func DecodeRecordWithAttrs(envelope []byte) (offset int64, attrs byte, key, value []byte, err error) {
	if len(envelope) < recordHeaderLen {
		return 0, 0, nil, nil, fmt.Errorf("%w: %d bytes is shorter than header (%d)", ErrInvalidRecord, len(envelope), recordHeaderLen)
	}
	if envelope[0] != RecordMagic {
		return 0, 0, nil, nil, fmt.Errorf("%w: bad magic 0x%02x", ErrInvalidRecord, envelope[0])
	}
	attrs = envelope[1]
	if IsBatch(attrs) {
		return 0, 0, nil, nil, fmt.Errorf("%w (attrs 0x%02x)", ErrBatchEnvelope, attrs)
	}
	offset = int64(binary.BigEndian.Uint64(envelope[2:10]))
	keyLen := binary.BigEndian.Uint32(envelope[10:14])
	if keyLen == nilKeyLen {
		return offset, attrs, nil, envelope[recordHeaderLen:], nil
	}
	if int64(keyLen) > int64(len(envelope)-recordHeaderLen) {
		return 0, 0, nil, nil, fmt.Errorf("%w: key length %d exceeds envelope", ErrInvalidRecord, keyLen)
	}
	key = envelope[recordHeaderLen : recordHeaderLen+int(keyLen)]
	value = envelope[recordHeaderLen+int(keyLen):]
	return offset, attrs, key, value, nil
}

// PeekAttrs returns the attrs byte of an envelope without decoding it.
// Callers use it to route between DecodeRecord[WithAttrs] (plain records) and
// DecodeBatchHeader (batch records, IsBatch(attrs) == true).
func PeekAttrs(envelope []byte) (attrs byte, err error) {
	if len(envelope) < recordHeaderLen {
		return 0, fmt.Errorf("%w: %d bytes is shorter than header (%d)", ErrInvalidRecord, len(envelope), recordHeaderLen)
	}
	if envelope[0] != RecordMagic {
		return 0, fmt.Errorf("%w: bad magic 0x%02x", ErrInvalidRecord, envelope[0])
	}
	return envelope[1], nil
}

// EncodeBatchRecord builds a BATCH record envelope: the embedded offset is
// the batch's BASE offset, the keyLen field carries the record count
// (count must be >= 1), and the value is the opaque batch payload. The batch
// bit of attrs is set automatically; the remaining attrs bits are preserved.
// The batch occupies logical offsets [baseOffset, baseOffset+count).
func EncodeBatchRecord(baseOffset int64, count int32, attrs byte, payload []byte) []byte {
	buf := make([]byte, recordHeaderLen+len(payload))
	buf[0] = RecordMagic
	buf[1] = AttrsWithBatch(attrs)
	binary.BigEndian.PutUint64(buf[2:10], uint64(baseOffset))
	binary.BigEndian.PutUint32(buf[10:14], uint32(count))
	copy(buf[recordHeaderLen:], payload)
	return buf
}

// DecodeBatchHeader parses a BATCH record envelope, returning the base
// offset, record count, attrs byte and the opaque batch payload (which
// aliases the input buffer). It fails with ErrInvalidRecord if the envelope
// is malformed, is not a batch record, or carries an invalid count.
func DecodeBatchHeader(envelope []byte) (baseOffset int64, count int32, attrs byte, payload []byte, err error) {
	if len(envelope) < recordHeaderLen {
		return 0, 0, 0, nil, fmt.Errorf("%w: %d bytes is shorter than header (%d)", ErrInvalidRecord, len(envelope), recordHeaderLen)
	}
	if envelope[0] != RecordMagic {
		return 0, 0, 0, nil, fmt.Errorf("%w: bad magic 0x%02x", ErrInvalidRecord, envelope[0])
	}
	attrs = envelope[1]
	if !IsBatch(attrs) {
		return 0, 0, 0, nil, fmt.Errorf("%w: not a batch record (attrs 0x%02x)", ErrInvalidRecord, attrs)
	}
	baseOffset = int64(binary.BigEndian.Uint64(envelope[2:10]))
	c := binary.BigEndian.Uint32(envelope[10:14])
	if c == 0 || c > math.MaxInt32 {
		return 0, 0, 0, nil, fmt.Errorf("%w: invalid batch record count %d", ErrInvalidRecord, c)
	}
	return baseOffset, int32(c), attrs, envelope[recordHeaderLen:], nil
}

// spanFromHeader returns the logical offset span of an envelope given (at
// least) its first recordHeaderLen bytes: the record count for a batch
// record, 1 otherwise. ok is false when a batch record carries an invalid
// count (zero or out of int32 range).
func spanFromHeader(hdr []byte) (span int64, ok bool) {
	if !IsBatch(hdr[1]) {
		return 1, true
	}
	c := binary.BigEndian.Uint32(hdr[10:14])
	if c == 0 || c > math.MaxInt32 {
		return 0, false
	}
	return int64(c), true
}

// envelopeHeader parses just the header of an envelope (plain or batch),
// returning the embedded (base) offset, the logical offset span (1 for plain
// records, count for batches) and the attrs byte.
func envelopeHeader(envelope []byte) (embOffset int64, span int64, attrs byte, err error) {
	if len(envelope) < recordHeaderLen {
		return 0, 0, 0, fmt.Errorf("%w: %d bytes is shorter than header (%d)", ErrInvalidRecord, len(envelope), recordHeaderLen)
	}
	if envelope[0] != RecordMagic {
		return 0, 0, 0, fmt.Errorf("%w: bad magic 0x%02x", ErrInvalidRecord, envelope[0])
	}
	attrs = envelope[1]
	embOffset = int64(binary.BigEndian.Uint64(envelope[2:10]))
	span, ok := spanFromHeader(envelope)
	if !ok {
		return 0, 0, 0, fmt.Errorf("%w: invalid batch record count", ErrInvalidRecord)
	}
	return embOffset, span, attrs, nil
}

// kafkaWireMask marks a batch envelope whose payload is a raw Kafka
// protocol record batch (magic v2), stored verbatim so the Kafka bridge can
// serve fetches without re-encoding.
const kafkaWireMask byte = 0x20

// IsKafkaWire reports whether the envelope payload is a raw Kafka record
// batch.
func IsKafkaWire(attrs byte) bool { return attrs&kafkaWireMask != 0 }

// AttrsWithKafkaWire returns attrs with the Kafka-wire payload bit set.
func AttrsWithKafkaWire(attrs byte) byte { return attrs | kafkaWireMask }

// EnvelopeSpan returns the base offset and logical record count of an
// envelope without decoding its payload (count is 1 for plain records).
func EnvelopeSpan(envelope []byte) (base int64, count int32, err error) {
	b, span, _, err := envelopeHeader(envelope)
	if err != nil {
		return 0, 0, err
	}
	return b, int32(span), nil
}
