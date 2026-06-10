package log

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Record envelope format, stored INSIDE the existing [4-byte BE length][payload]
// segment framing:
//
//	payload = [magic 1B = 0x47][attrs 1B][offset 8B BE]
//	          [keyLen 4B BE, 0xFFFFFFFF = nil key][key][value]
//
// attrs bit layout: bits 0-2 = compression codec of the value
// (0=none, 1=gzip, 2=snappy, 3=lz4); bit 3 = control record (transaction
// commit/abort marker, never surfaced to consumers); bits 4-7 reserved
// (must be 0).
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
)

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
