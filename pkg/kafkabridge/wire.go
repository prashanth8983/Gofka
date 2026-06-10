package kafkabridge

import (
	"encoding/binary"
	"errors"
	"math"
)

// errShortRead is returned when a request body ends before a field does.
var errShortRead = errors.New("kafkabridge: truncated request")

// reader is a cursor over a request payload. All multi-byte integers on the
// Kafka wire are big-endian. The first decoding error sticks; subsequent
// reads return zero values so call sites stay linear.
type reader struct {
	buf []byte
	off int
	err error
}

func (r *reader) fail() {
	if r.err == nil {
		r.err = errShortRead
	}
}

func (r *reader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || r.off+n > len(r.buf) {
		r.fail()
		return nil
	}
	b := r.buf[r.off : r.off+n]
	r.off += n
	return b
}

func (r *reader) int8() int8 {
	b := r.take(1)
	if b == nil {
		return 0
	}
	return int8(b[0])
}

func (r *reader) int16() int16 {
	b := r.take(2)
	if b == nil {
		return 0
	}
	return int16(binary.BigEndian.Uint16(b))
}

func (r *reader) int32() int32 {
	b := r.take(4)
	if b == nil {
		return 0
	}
	return int32(binary.BigEndian.Uint32(b))
}

func (r *reader) int64() int64 {
	b := r.take(8)
	if b == nil {
		return 0
	}
	return int64(binary.BigEndian.Uint64(b))
}

func (r *reader) bool() bool {
	return r.int8() != 0
}

// string reads a STRING: int16 length then bytes (length must be >= 0).
func (r *reader) string() string {
	n := r.int16()
	if n < 0 {
		r.fail()
		return ""
	}
	return string(r.take(int(n)))
}

// nullableString reads a NULLABLE_STRING: int16 length, -1 means null.
func (r *reader) nullableString() (string, bool) {
	n := r.int16()
	if n < 0 {
		return "", false
	}
	return string(r.take(int(n))), true
}

// nullableBytes reads NULLABLE_BYTES: int32 length, -1 means null.
func (r *reader) nullableBytes() []byte {
	n := r.int32()
	if n < 0 {
		return nil
	}
	return r.take(int(n))
}

// arrayLen reads an ARRAY length; -1 denotes a null array.
func (r *reader) arrayLen() int32 {
	n := r.int32()
	if n < -1 || int64(n) > int64(len(r.buf)-r.off) {
		r.fail()
		return 0
	}
	return n
}

// writer builds a response body.
type writer struct {
	b []byte
}

func (w *writer) int8(v int8)   { w.b = append(w.b, byte(v)) }
func (w *writer) int16(v int16) { w.b = binary.BigEndian.AppendUint16(w.b, uint16(v)) }
func (w *writer) int32(v int32) { w.b = binary.BigEndian.AppendUint32(w.b, uint32(v)) }
func (w *writer) int64(v int64) { w.b = binary.BigEndian.AppendUint64(w.b, uint64(v)) }
func (w *writer) bool(v bool) {
	if v {
		w.int8(1)
	} else {
		w.int8(0)
	}
}

func (w *writer) raw(p []byte) { w.b = append(w.b, p...) }

func (w *writer) string(s string) {
	if len(s) > math.MaxInt16 {
		s = s[:math.MaxInt16]
	}
	w.int16(int16(len(s)))
	w.b = append(w.b, s...)
}

// nullString writes a null NULLABLE_STRING.
func (w *writer) nullString() { w.int16(-1) }

// bytes writes BYTES / NULLABLE_BYTES; nil encodes a zero-length value, use
// nullBytes for an explicit null.
func (w *writer) bytes(p []byte) {
	w.int32(int32(len(p)))
	w.b = append(w.b, p...)
}

func (w *writer) arrayLen(n int) { w.int32(int32(n)) }

func (w *writer) int32Array(vs []int32) {
	w.arrayLen(len(vs))
	for _, v := range vs {
		w.int32(v)
	}
}
