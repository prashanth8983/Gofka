package log

import (
	"bytes"
	"testing"
)

func TestAttrsCodecHelpers(t *testing.T) {
	for _, codec := range []byte{CodecNone, CodecGzip, CodecSnappy, CodecLZ4} {
		attrs := AttrsWithCodec(0, codec)
		if got := CodecFromAttrs(attrs); got != codec {
			t.Errorf("CodecFromAttrs(AttrsWithCodec(0, %d)) = %d, want %d", codec, got, codec)
		}
	}

	// Reserved high bits must be preserved when setting the codec.
	attrs := AttrsWithCodec(0xF8, CodecSnappy)
	if attrs != 0xF8|CodecSnappy {
		t.Errorf("AttrsWithCodec(0xF8, snappy) = 0x%02x, want 0x%02x", attrs, 0xF8|CodecSnappy)
	}
	if CodecFromAttrs(attrs) != CodecSnappy {
		t.Errorf("CodecFromAttrs(0x%02x) = %d, want %d", attrs, CodecFromAttrs(attrs), CodecSnappy)
	}

	// Replacing the codec keeps the reserved bits and drops the old codec.
	attrs = AttrsWithCodec(attrs, CodecGzip)
	if attrs != 0xF8|CodecGzip {
		t.Errorf("re-set codec: attrs = 0x%02x, want 0x%02x", attrs, 0xF8|CodecGzip)
	}
}

func TestEncodeDecodeRecordWithAttrs(t *testing.T) {
	key := []byte("k1")
	value := []byte("compressed-bytes")

	for _, codec := range []byte{CodecNone, CodecGzip, CodecSnappy, CodecLZ4} {
		env := EncodeRecordWithAttrs(42, key, value, AttrsWithCodec(0, codec))

		offset, attrs, gotKey, gotValue, err := DecodeRecordWithAttrs(env)
		if err != nil {
			t.Fatalf("codec %d: DecodeRecordWithAttrs: %v", codec, err)
		}
		if offset != 42 {
			t.Errorf("codec %d: offset = %d, want 42", codec, offset)
		}
		if CodecFromAttrs(attrs) != codec {
			t.Errorf("codec %d: round-tripped codec = %d", codec, CodecFromAttrs(attrs))
		}
		if !bytes.Equal(gotKey, key) || !bytes.Equal(gotValue, value) {
			t.Errorf("codec %d: key/value mismatch: %q/%q", codec, gotKey, gotValue)
		}

		// The attrs-less decoder must still work on the same envelope.
		offset2, key2, value2, err := DecodeRecord(env)
		if err != nil {
			t.Fatalf("codec %d: DecodeRecord: %v", codec, err)
		}
		if offset2 != 42 || !bytes.Equal(key2, key) || !bytes.Equal(value2, value) {
			t.Errorf("codec %d: DecodeRecord mismatch", codec)
		}
	}
}

func TestEncodeRecordDelegatesWithZeroAttrs(t *testing.T) {
	env := EncodeRecord(7, []byte("k"), []byte("v"))
	_, attrs, _, _, err := DecodeRecordWithAttrs(env)
	if err != nil {
		t.Fatalf("DecodeRecordWithAttrs: %v", err)
	}
	if attrs != 0 {
		t.Errorf("EncodeRecord attrs = 0x%02x, want 0", attrs)
	}
}

func TestEncodeRecordWithAttrsNilKey(t *testing.T) {
	env := EncodeRecordWithAttrs(0, nil, []byte("v"), AttrsWithCodec(0, CodecLZ4))
	_, attrs, key, value, err := DecodeRecordWithAttrs(env)
	if err != nil {
		t.Fatalf("DecodeRecordWithAttrs: %v", err)
	}
	if key != nil {
		t.Errorf("nil key round-tripped as %v", key)
	}
	if CodecFromAttrs(attrs) != CodecLZ4 {
		t.Errorf("codec = %d, want lz4", CodecFromAttrs(attrs))
	}
	if !bytes.Equal(value, []byte("v")) {
		t.Errorf("value = %q", value)
	}
}

func TestAppendKeyedWithAttrsRoundTrip(t *testing.T) {
	logDir := t.TempDir()
	l, err := NewLog(logDir)
	if err != nil {
		t.Fatalf("NewLog: %v", err)
	}
	defer l.Close()

	attrsIn := AttrsWithCodec(0, CodecGzip)
	offset, err := l.AppendKeyedWithAttrs([]byte("user-1"), []byte("gzip-payload"), attrsIn)
	if err != nil {
		t.Fatalf("AppendKeyedWithAttrs: %v", err)
	}

	// ReadRecord (attrs-unaware) must return the stored key/value.
	key, value, err := l.ReadRecord(offset)
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	if !bytes.Equal(key, []byte("user-1")) || !bytes.Equal(value, []byte("gzip-payload")) {
		t.Errorf("ReadRecord = %q/%q", key, value)
	}

	// The attrs byte must survive storage: read the raw envelope back.
	envs, _, err := l.ReadBatch(offset, 1)
	if err != nil {
		t.Fatalf("ReadBatch: %v", err)
	}
	if len(envs) != 1 {
		t.Fatalf("ReadBatch returned %d envelopes, want 1", len(envs))
	}
	gotOffset, attrs, _, _, err := DecodeRecordWithAttrs(envs[0])
	if err != nil {
		t.Fatalf("DecodeRecordWithAttrs: %v", err)
	}
	if gotOffset != offset {
		t.Errorf("envelope offset = %d, want %d", gotOffset, offset)
	}
	if attrs != attrsIn {
		t.Errorf("stored attrs = 0x%02x, want 0x%02x", attrs, attrsIn)
	}

	// AppendKeyed must still write attrs 0.
	offset2, err := l.AppendKeyed([]byte("user-2"), []byte("plain"))
	if err != nil {
		t.Fatalf("AppendKeyed: %v", err)
	}
	envs2, _, err := l.ReadBatch(offset2, 1)
	if err != nil || len(envs2) != 1 {
		t.Fatalf("ReadBatch(offset2): %v (%d envelopes)", err, len(envs2))
	}
	_, attrs2, _, _, err := DecodeRecordWithAttrs(envs2[0])
	if err != nil {
		t.Fatalf("DecodeRecordWithAttrs: %v", err)
	}
	if attrs2 != 0 {
		t.Errorf("AppendKeyed attrs = 0x%02x, want 0", attrs2)
	}
}
