package broker

import (
	"bytes"
	"strings"
	"testing"

	"github.com/prashanth8983/gofka/pkg/compression"
	"github.com/prashanth8983/gofka/pkg/log"
)

// produceCompressed compresses value with the given codec and produces it
// through ProduceRecordCompressed, mimicking what a producer client does.
func produceCompressed(t *testing.T, b *Broker, topic string, codec compression.CompressionType, value []byte) int64 {
	t.Helper()
	c, err := compression.NewCompressor(codec)
	if err != nil {
		t.Fatalf("NewCompressor(%v): %v", codec, err)
	}
	compressed, err := c.Compress(value)
	if err != nil {
		t.Fatalf("Compress(%v): %v", codec, err)
	}
	offset, err := b.ProduceRecordCompressed(topic, 0, nil, compressed, int32(codec), 1, 2000, "", 0)
	if err != nil {
		t.Fatalf("ProduceRecordCompressed(%v): %v", codec, err)
	}
	return offset
}

func TestProduceCompressedConsumeReturnsOriginal(t *testing.T) {
	b := newTestBroker(t, "compress-broker", 9970)

	original := []byte(strings.Repeat("gofka compresses repetitive payloads well. ", 50))

	codecs := []compression.CompressionType{
		compression.Gzip,
		compression.Snappy,
		compression.LZ4,
	}
	offsets := make([]int64, len(codecs))
	for i, codec := range codecs {
		offsets[i] = produceCompressed(t, b, "compressed-topic", codec, original)
	}

	// ConsumeBatch must hand back the ORIGINAL (decompressed) values.
	msgs, _, err := b.ConsumeBatch("compressed-topic", 0, 0, 1<<20)
	if err != nil {
		t.Fatalf("ConsumeBatch: %v", err)
	}
	if len(msgs) != len(codecs) {
		t.Fatalf("ConsumeBatch returned %d messages, want %d", len(msgs), len(codecs))
	}
	for i, msg := range msgs {
		if !bytes.Equal(msg, original) {
			t.Errorf("codec %v: ConsumeBatch value mismatch (got %d bytes, want %d)", codecs[i], len(msg), len(original))
		}
	}

	// ConsumeMessage must decompress too.
	for i, codec := range codecs {
		msg, err := b.ConsumeMessage("compressed-topic", 0, offsets[i])
		if err != nil {
			t.Fatalf("ConsumeMessage(codec %v): %v", codec, err)
		}
		if !bytes.Equal(msg, original) {
			t.Errorf("codec %v: ConsumeMessage value mismatch", codec)
		}
	}

	// The stored envelope must hold the COMPRESSED bytes with the codec in
	// attrs (replication copies envelopes verbatim, so this is what crosses
	// the wire between brokers).
	plog, err := b.getOrCreateLogForPartition("compressed-topic", 0)
	if err != nil {
		t.Fatalf("getOrCreateLogForPartition: %v", err)
	}
	envs, _, err := plog.ReadBatch(offsets[0], 1)
	if err != nil || len(envs) == 0 {
		t.Fatalf("ReadBatch: %v (%d envelopes)", err, len(envs))
	}
	_, attrs, _, storedValue, err := log.DecodeRecordWithAttrs(envs[0])
	if err != nil {
		t.Fatalf("DecodeRecordWithAttrs: %v", err)
	}
	if log.CodecFromAttrs(attrs) != log.CodecGzip {
		t.Errorf("stored codec = %d, want gzip(%d)", log.CodecFromAttrs(attrs), log.CodecGzip)
	}
	if bytes.Equal(storedValue, original) {
		t.Error("stored value is uncompressed; expected gzip bytes")
	}
	if len(storedValue) >= len(original) {
		t.Errorf("stored value (%d bytes) not smaller than original (%d bytes)", len(storedValue), len(original))
	}
}

func TestProduceCodecZeroStoredUncompressed(t *testing.T) {
	b := newTestBroker(t, "codec0-broker", 9971)

	value := []byte("plain value, codec 0")
	offset, err := b.ProduceRecordCompressed("plain-topic", 0, []byte("k"), value, 0, 1, 2000, "", 0)
	if err != nil {
		t.Fatalf("ProduceRecordCompressed(codec 0): %v", err)
	}

	plog, err := b.getOrCreateLogForPartition("plain-topic", 0)
	if err != nil {
		t.Fatalf("getOrCreateLogForPartition: %v", err)
	}
	envs, _, err := plog.ReadBatch(offset, 1)
	if err != nil || len(envs) == 0 {
		t.Fatalf("ReadBatch: %v (%d envelopes)", err, len(envs))
	}
	_, attrs, _, storedValue, err := log.DecodeRecordWithAttrs(envs[0])
	if err != nil {
		t.Fatalf("DecodeRecordWithAttrs: %v", err)
	}
	if log.CodecFromAttrs(attrs) != log.CodecNone {
		t.Errorf("stored codec = %d, want 0", log.CodecFromAttrs(attrs))
	}
	if !bytes.Equal(storedValue, value) {
		t.Errorf("stored value = %q, want %q", storedValue, value)
	}

	msg, err := b.ConsumeMessage("plain-topic", 0, offset)
	if err != nil {
		t.Fatalf("ConsumeMessage: %v", err)
	}
	if !bytes.Equal(msg, value) {
		t.Errorf("ConsumeMessage = %q, want %q", msg, value)
	}
}

func TestProduceInvalidCodecRejected(t *testing.T) {
	b := newTestBroker(t, "badcodec-broker", 9972)

	for _, codec := range []int32{-1, 4, 99} {
		_, err := b.ProduceRecordCompressed("bad-codec-topic", 0, nil, []byte("v"), codec, 1, 2000, "", 0)
		if err == nil {
			t.Errorf("codec %d: expected error, got nil", codec)
			continue
		}
		if !strings.Contains(err.Error(), "invalid compression codec") {
			t.Errorf("codec %d: unexpected error: %v", codec, err)
		}
	}
}

func TestConsumeCorruptCompressedValue(t *testing.T) {
	b := newTestBroker(t, "corrupt-broker", 9973)

	// Claim gzip but store bytes that are not valid gzip: serving must fail
	// with a corrupt-record error rather than returning garbage.
	_, err := b.ProduceRecordCompressed("corrupt-topic", 0, nil, []byte("definitely not gzip"), int32(compression.Gzip), 1, 2000, "", 0)
	if err != nil {
		t.Fatalf("ProduceRecordCompressed: %v", err)
	}

	if _, _, err := b.ConsumeBatch("corrupt-topic", 0, 0, 1<<20); err == nil {
		t.Error("ConsumeBatch: expected corrupt-record error, got nil")
	} else if !strings.Contains(err.Error(), "corrupt record") {
		t.Errorf("ConsumeBatch: unexpected error: %v", err)
	}

	if _, err := b.ConsumeMessage("corrupt-topic", 0, 0); err == nil {
		t.Error("ConsumeMessage: expected corrupt-record error, got nil")
	} else if !strings.Contains(err.Error(), "corrupt record") {
		t.Errorf("ConsumeMessage: unexpected error: %v", err)
	}
}
