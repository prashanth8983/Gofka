package kafkabridge

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/prashanth8983/gofka/pkg/compression"
)

// TestVarintZigzagGolden pins the zigzag varint encoding (Kafka records use
// protobuf-style signed varints, which is exactly what encoding/binary's
// Varint implements).
func TestVarintZigzagGolden(t *testing.T) {
	cases := []struct {
		v    int64
		want []byte
	}{
		{0, []byte{0x00}},
		{-1, []byte{0x01}},
		{1, []byte{0x02}},
		{-2, []byte{0x03}},
		{63, []byte{0x7e}},
		{-64, []byte{0x7f}},
		{64, []byte{0x80, 0x01}},
		{-65, []byte{0x81, 0x01}},
		{300, []byte{0xd8, 0x04}},
		{-301, []byte{0xd9, 0x04}},
	}
	for _, c := range cases {
		got := binary.AppendVarint(nil, c.v)
		if !bytes.Equal(got, c.want) {
			t.Errorf("varint(%d) = %x, want %x", c.v, got, c.want)
		}
		back, n := binary.Varint(c.want)
		if n != len(c.want) || back != c.v {
			t.Errorf("varint decode %x = (%d,%d), want (%d,%d)", c.want, back, n, c.v, len(c.want))
		}
	}
}

// goldenBatch hand-assembles the record batch v2 for a single record
// {offset 5, key "k", value "v"} field by field. The CRC is computed over
// the manually built attributes..end region with the stdlib Castagnoli
// table — the layout itself is fully hand-specified.
func goldenBatch(t *testing.T) []byte {
	t.Helper()
	record := []byte{
		0x00,       // record attributes
		0x00,       // timestampDelta varint(0)
		0x00,       // offsetDelta varint(0)
		0x02, 0x6b, // keyLen varint(1), 'k'
		0x02, 0x76, // valueLen varint(1), 'v'
		0x00, // headerCount varint(0)
	}
	body := append([]byte{0x10}, record...) // record length varint(8) = 0x10

	var exp []byte
	exp = append(exp, 0, 0, 0, 0, 0, 0, 0, 5) // baseOffset = 5
	exp = append(exp, 0, 0, 0, 58)            // batchLength = 49 + len(body)=9
	exp = append(exp, 0xff, 0xff, 0xff, 0xff) // partitionLeaderEpoch = -1
	exp = append(exp, 2)                      // magic
	exp = append(exp, 0, 0, 0, 0)             // crc placeholder
	exp = append(exp, 0, 0)                   // attributes
	exp = append(exp, 0, 0, 0, 0)             // lastOffsetDelta = 0
	exp = append(exp, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff) // baseTimestamp = -1
	exp = append(exp, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff) // maxTimestamp = -1
	exp = append(exp, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff) // producerId = -1
	exp = append(exp, 0xff, 0xff)             // producerEpoch = -1
	exp = append(exp, 0xff, 0xff, 0xff, 0xff) // baseSequence = -1
	exp = append(exp, 0, 0, 0, 1)             // recordCount = 1
	exp = append(exp, body...)

	if len(exp) != 70 {
		t.Fatalf("golden batch is %d bytes, want 70", len(exp))
	}
	crc := crc32.Checksum(exp[21:], crc32.MakeTable(crc32.Castagnoli))
	binary.BigEndian.PutUint32(exp[17:21], crc)
	return exp
}

func TestEncodeRecordBatchGolden(t *testing.T) {
	got := encodeRecordBatch([]Record{{Offset: 5, Key: []byte("k"), Value: []byte("v")}})
	want := goldenBatch(t)
	if !bytes.Equal(got, want) {
		t.Fatalf("encodeRecordBatch mismatch:\n got  %x\n want %x", got, want)
	}
}

func TestDecodeRecordBatchGolden(t *testing.T) {
	batches, err := decodeRecordBatches(goldenBatch(t))
	if err != nil {
		t.Fatalf("decode golden: %v", err)
	}
	if len(batches) != 1 || len(batches[0].records) != 1 {
		t.Fatalf("got %d batches / records, want 1/1", len(batches))
	}
	b := batches[0]
	if b.baseOffset != 5 || b.producerID != -1 || b.producerEpoch != -1 || b.baseSequence != -1 {
		t.Fatalf("batch header mismatch: %+v", b)
	}
	r := b.records[0]
	if string(r.key) != "k" || string(r.value) != "v" || r.offsetDelta != 0 {
		t.Fatalf("record mismatch: %+v", r)
	}
}

func TestRecordBatchRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		recs []Record
	}{
		{"single nil key", []Record{{Offset: 0, Key: nil, Value: []byte("hello")}}},
		{"empty key vs nil key", []Record{
			{Offset: 7, Key: []byte{}, Value: []byte("a")},
			{Offset: 8, Key: nil, Value: []byte("b")},
		}},
		{"offset gaps (compaction holes)", []Record{
			{Offset: 100, Key: []byte("k1"), Value: []byte("v1")},
			{Offset: 103, Key: []byte("k2"), Value: nil},
			{Offset: 110, Key: nil, Value: []byte("v3")},
		}},
		{"larger payloads", []Record{
			{Offset: 42, Key: bytes.Repeat([]byte("K"), 300), Value: bytes.Repeat([]byte("V"), 5000)},
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			enc := encodeRecordBatch(c.recs)
			batches, err := decodeRecordBatches(enc)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if len(batches) != 1 {
				t.Fatalf("got %d batches, want 1", len(batches))
			}
			b := batches[0]
			if b.baseOffset != c.recs[0].Offset {
				t.Fatalf("baseOffset %d, want %d", b.baseOffset, c.recs[0].Offset)
			}
			if len(b.records) != len(c.recs) {
				t.Fatalf("got %d records, want %d", len(b.records), len(c.recs))
			}
			for i, r := range b.records {
				want := c.recs[i]
				if b.baseOffset+r.offsetDelta != want.Offset {
					t.Errorf("record %d offset %d, want %d", i, b.baseOffset+r.offsetDelta, want.Offset)
				}
				if !bytes.Equal(r.key, want.Key) || (r.key == nil) != (want.Key == nil) {
					t.Errorf("record %d key %v, want %v", i, r.key, want.Key)
				}
				if !bytes.Equal(r.value, want.Value) {
					t.Errorf("record %d value %q, want %q", i, r.value, want.Value)
				}
			}
		})
	}
}

func TestDecodeMultipleBatches(t *testing.T) {
	enc := append(
		encodeRecordBatch([]Record{{Offset: 0, Key: []byte("a"), Value: []byte("1")}}),
		encodeRecordBatch([]Record{{Offset: 1, Key: []byte("b"), Value: []byte("2")}, {Offset: 2, Value: []byte("3")}})...,
	)
	batches, err := decodeRecordBatches(enc)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(batches) != 2 || len(batches[0].records) != 1 || len(batches[1].records) != 2 {
		t.Fatalf("unexpected shape: %d batches", len(batches))
	}
	if batches[1].baseOffset != 1 {
		t.Fatalf("second batch baseOffset %d, want 1", batches[1].baseOffset)
	}
}

// recompress rebuilds an uncompressed batch produced by encodeRecordBatch
// with its records section compressed using the given Kafka codec, fixing
// up batchLength, attributes and the CRC — i.e. what a compressing producer
// puts on the wire.
func recompress(t *testing.T, batch []byte, codec int16) []byte {
	t.Helper()
	c, err := compression.NewCompressor(compression.CompressionType(codec))
	if err != nil {
		t.Fatalf("compressor: %v", err)
	}
	compressed, err := c.Compress(batch[recordBatchHeaderLen:])
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	out := make([]byte, 0, recordBatchHeaderLen+len(compressed))
	out = append(out, batch[:recordBatchHeaderLen]...)
	out = append(out, compressed...)
	binary.BigEndian.PutUint32(out[8:12], uint32(recordBatchLengthBase+len(compressed)))
	binary.BigEndian.PutUint16(out[21:23], uint16(codec)) // attributes: compression bits
	binary.BigEndian.PutUint32(out[17:21], crc32.Checksum(out[21:], castagnoli))
	return out
}

func TestDecodeCompressedBatches(t *testing.T) {
	recs := []Record{
		{Offset: 0, Key: []byte("alpha"), Value: bytes.Repeat([]byte("x"), 1000)},
		{Offset: 1, Key: nil, Value: []byte("beta")},
	}
	plain := encodeRecordBatch(recs)

	for codec, name := range map[int16]string{1: "gzip", 2: "snappy", 3: "lz4"} {
		t.Run(name, func(t *testing.T) {
			batches, err := decodeRecordBatches(recompress(t, plain, codec))
			if err != nil {
				t.Fatalf("decode %s: %v", name, err)
			}
			if len(batches) != 1 || len(batches[0].records) != 2 {
				t.Fatalf("unexpected shape")
			}
			if !bytes.Equal(batches[0].records[0].value, recs[0].Value) ||
				!bytes.Equal(batches[0].records[1].value, recs[1].Value) {
				t.Fatal("values corrupted through compression round trip")
			}
			if batches[0].records[1].key != nil {
				t.Fatal("nil key not preserved")
			}
		})
	}
}

func TestDecodeErrors(t *testing.T) {
	plain := encodeRecordBatch([]Record{{Offset: 0, Key: []byte("k"), Value: []byte("v")}})

	t.Run("crc mismatch", func(t *testing.T) {
		bad := append([]byte(nil), plain...)
		bad[len(bad)-1] ^= 0xff
		if _, err := decodeRecordBatches(bad); !errors.Is(err, errCorruptBatch) {
			t.Fatalf("got %v, want errCorruptBatch", err)
		}
	})
	t.Run("zstd unsupported", func(t *testing.T) {
		bad := append([]byte(nil), plain...)
		binary.BigEndian.PutUint16(bad[21:23], 4) // zstd
		binary.BigEndian.PutUint32(bad[17:21], crc32.Checksum(bad[21:], castagnoli))
		if _, err := decodeRecordBatches(bad); !errors.Is(err, errUnsupportedCompression) {
			t.Fatalf("got %v, want errUnsupportedCompression", err)
		}
	})
	t.Run("old magic", func(t *testing.T) {
		bad := append([]byte(nil), plain...)
		bad[16] = 1
		if _, err := decodeRecordBatches(bad); !errors.Is(err, errUnsupportedMagic) {
			t.Fatalf("got %v, want errUnsupportedMagic", err)
		}
	})
	t.Run("truncated", func(t *testing.T) {
		if _, err := decodeRecordBatches(plain[:30]); !errors.Is(err, errCorruptBatch) {
			t.Fatalf("got %v, want errCorruptBatch", err)
		}
	})
}
