package kafkabridge

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// TestPatchBaseOffsetKeepsCRCValid is the golden CRC-patch proof: build a
// batch with EncodeRecordBatch-equivalent bytes, patch baseOffset (and the
// leader epoch), and verify (a) the four CRC bytes are untouched and (b)
// the full decoder — which re-computes crc32c over attributes..end —
// still accepts the batch and reads the new offsets.
func TestPatchBaseOffsetKeepsCRCValid(t *testing.T) {
	batch := encodeRecordBatch([]Record{
		{Offset: 0, Key: []byte("k0"), Value: []byte("v0")},
		{Offset: 1, Key: nil, Value: []byte("v1")},
		{Offset: 2, Key: []byte("k2"), Value: bytes.Repeat([]byte("x"), 2048)},
	})
	origCRC := binary.BigEndian.Uint32(batch[crcOffset : crcOffset+4])

	PatchBaseOffset(batch, 123456789)
	PatchPartitionLeaderEpoch(batch, 7)

	if got := binary.BigEndian.Uint32(batch[crcOffset : crcOffset+4]); got != origCRC {
		t.Fatalf("crc bytes changed by patching: %#x -> %#x", origCRC, got)
	}
	if got := int64(binary.BigEndian.Uint64(batch[0:8])); got != 123456789 {
		t.Fatalf("baseOffset = %d after patch", got)
	}
	if got := int32(binary.BigEndian.Uint32(batch[12:16])); got != 7 {
		t.Fatalf("partitionLeaderEpoch = %d after patch", got)
	}

	// decodeRecordBatches re-verifies the CRC; a stale CRC would error.
	decoded, err := decodeRecordBatches(batch)
	if err != nil {
		t.Fatalf("decode after patch: %v", err)
	}
	if decoded[0].baseOffset != 123456789 {
		t.Fatalf("decoded baseOffset = %d", decoded[0].baseOffset)
	}
	for i, r := range decoded[0].records {
		if want := int64(123456789 + i); decoded[0].baseOffset+r.offsetDelta != want {
			t.Errorf("record %d absolute offset = %d, want %d", i, decoded[0].baseOffset+r.offsetDelta, want)
		}
	}

	// And the slicer agrees the CRC is still good.
	sliced, err := ValidateAndSliceBatches(batch)
	if err != nil || len(sliced) != 1 {
		t.Fatalf("slice after patch: %v (%d batches)", err, len(sliced))
	}
	if !sliced[0].CRCOk {
		t.Fatal("CRCOk = false after patching baseOffset")
	}
}

func TestValidateAndSliceBatchesMulti(t *testing.T) {
	b1 := encodeRecordBatch([]Record{{Offset: 0, Key: []byte("a"), Value: []byte("1")}})
	b2 := recompress(t, encodeRecordBatch([]Record{
		{Offset: 1, Key: []byte("b"), Value: bytes.Repeat([]byte("y"), 500)},
		{Offset: 2, Key: nil, Value: []byte("3")},
	}), 1 /* gzip */)
	b3 := encodeRecordBatch([]Record{
		{Offset: 3, Value: []byte("4")},
		{Offset: 4, Value: []byte("5")},
		{Offset: 5, Value: []byte("6")},
	})

	var set []byte
	set = append(set, b1...)
	set = append(set, b2...)
	set = append(set, b3...)

	got, err := ValidateAndSliceBatches(set)
	if err != nil {
		t.Fatalf("slice: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("sliced %d batches, want 3", len(got))
	}
	wantCounts := []int32{1, 2, 3}
	wantCompressed := []bool{false, true, false}
	wantBytes := [][]byte{b1, b2, b3}
	for i, rb := range got {
		if !rb.CRCOk {
			t.Errorf("batch %d: CRCOk = false", i)
		}
		if rb.RecordCount != wantCounts[i] {
			t.Errorf("batch %d: RecordCount = %d, want %d", i, rb.RecordCount, wantCounts[i])
		}
		if rb.Compressed != wantCompressed[i] {
			t.Errorf("batch %d: Compressed = %v, want %v", i, rb.Compressed, wantCompressed[i])
		}
		if !bytes.Equal(rb.Bytes, wantBytes[i]) {
			t.Errorf("batch %d: bytes not sliced verbatim", i)
		}
	}
}

func TestValidateAndSliceBatchesErrors(t *testing.T) {
	good := encodeRecordBatch([]Record{{Offset: 0, Key: []byte("k"), Value: []byte("v")}})

	t.Run("corrupt crc flagged not fatal", func(t *testing.T) {
		bad := append([]byte(nil), good...)
		bad[len(bad)-1] ^= 0xff // flip a record byte: inside CRC region
		got, err := ValidateAndSliceBatches(bad)
		if err != nil || len(got) != 1 {
			t.Fatalf("slice: %v (%d batches)", err, len(got))
		}
		if got[0].CRCOk {
			t.Fatal("CRCOk = true for corrupted payload")
		}
	})
	t.Run("truncated", func(t *testing.T) {
		if _, err := ValidateAndSliceBatches(good[:40]); !errors.Is(err, errCorruptBatch) {
			t.Fatalf("got %v, want errCorruptBatch", err)
		}
	})
	t.Run("bad batch length", func(t *testing.T) {
		bad := append([]byte(nil), good...)
		binary.BigEndian.PutUint32(bad[8:12], uint32(len(bad))) // overruns input
		if _, err := ValidateAndSliceBatches(bad); !errors.Is(err, errCorruptBatch) {
			t.Fatalf("got %v, want errCorruptBatch", err)
		}
	})
	t.Run("old magic", func(t *testing.T) {
		bad := append([]byte(nil), good...)
		bad[16] = 1
		if _, err := ValidateAndSliceBatches(bad); !errors.Is(err, errUnsupportedMagic) {
			t.Fatalf("got %v, want errUnsupportedMagic", err)
		}
	})
	t.Run("empty input", func(t *testing.T) {
		got, err := ValidateAndSliceBatches(nil)
		if err != nil || len(got) != 0 {
			t.Fatalf("got %v batches, err %v", got, err)
		}
	})
}

func TestAssembleFetchRecords(t *testing.T) {
	b1 := encodeRecordBatch([]Record{{Offset: 0, Value: []byte("1")}})
	b2 := encodeRecordBatch([]Record{{Offset: 1, Value: []byte("2")}})

	if got := AssembleFetchRecords(nil); got != nil {
		t.Fatalf("nil input: got %d bytes", len(got))
	}
	if got := AssembleFetchRecords([][]byte{b1}); !bytes.Equal(got, b1) {
		t.Fatal("single batch not returned verbatim")
	}
	got := AssembleFetchRecords([][]byte{b1, b2})
	want := append(append([]byte(nil), b1...), b2...)
	if !bytes.Equal(got, want) {
		t.Fatal("concatenation mismatch")
	}
	// The concatenation must itself be a parseable record set.
	sliced, err := ValidateAndSliceBatches(got)
	if err != nil || len(sliced) != 2 {
		t.Fatalf("reslice: %v (%d batches)", err, len(sliced))
	}
}

func TestPatchPanicsOnShortSlice(t *testing.T) {
	for name, fn := range map[string]func(){
		"PatchBaseOffset":           func() { PatchBaseOffset(make([]byte, 10), 1) },
		"PatchPartitionLeaderEpoch": func() { PatchPartitionLeaderEpoch(make([]byte, 10), 1) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic on short slice")
				}
			}()
			fn()
		})
	}
}

// TestProduceFastPathRejectsCorruptCRC drives the handler-level decision:
// a BatchBackend-capable server must answer CORRUPT_MESSAGE (2) for a
// single batch whose CRC does not match, without invoking the backend.
func TestProduceFastPathRejectsCorruptCRC(t *testing.T) {
	fb := newBatchFake()
	fb.ensureTopic("crc")
	s := NewServer(fb)

	batch := encodeRecordBatch([]Record{{Offset: 0, Value: []byte("v")}})
	batch[len(batch)-1] ^= 0xff
	code, base := s.producePartition("crc", 0, batch)
	if code != errCorruptMessage || base != -1 {
		t.Fatalf("got code %d base %d, want %d/-1", code, base, errCorruptMessage)
	}
	if n := fb.produceRawCalls.Load(); n != 0 {
		t.Fatalf("backend invoked %d times for corrupt batch", n)
	}
}

// TestProduceFastPathMultiBatchFallsBack: multi-batch record sets take the
// per-record fallback even on a BatchBackend.
func TestProduceFastPathMultiBatchFallsBack(t *testing.T) {
	fb := newBatchFake()
	fb.ensureTopic("multi")
	s := NewServer(fb)

	set := append(
		encodeRecordBatch([]Record{{Offset: 0, Value: []byte("a")}}),
		encodeRecordBatch([]Record{{Offset: 0, Value: []byte("b")}, {Offset: 1, Value: []byte("c")}})...,
	)
	code, base := s.producePartition("multi", 0, set)
	if code != errNone || base != 0 {
		t.Fatalf("got code %d base %d, want 0/0", code, base)
	}
	if n := fb.produceRawCalls.Load(); n != 0 {
		t.Fatalf("fast path used for multi-batch set (%d calls)", n)
	}
	if got, _ := fb.LatestOffset("multi", 0); got != 3 {
		t.Fatalf("high watermark %d after fallback produce, want 3", got)
	}
}

// TestFetchServesUpToPartitionMaxBytes verifies fetch sizing: a partition
// asking for 4 MiB gets ~4 MiB of concatenated raw batches (multiple
// batches per response), and a small cap still yields at least one batch.
func TestFetchServesUpToPartitionMaxBytes(t *testing.T) {
	fb := newBatchFake()
	fb.ensureTopic("big")
	s := NewServer(fb)

	// 96 batches x ~64 KiB = ~6 MiB stored.
	const perBatch = 64
	val := bytes.Repeat([]byte("z"), 1024)
	next := int64(0)
	for i := 0; i < 96; i++ {
		recs := make([]Record, perBatch)
		for j := range recs {
			recs[j] = Record{Offset: next + int64(j), Value: val}
		}
		raw, err := ValidateAndSliceBatches(encodeRecordBatch(recs))
		if err != nil {
			t.Fatal(err)
		}
		base, err := fb.ProduceRawBatch("big", 0, raw[0])
		if err != nil {
			t.Fatal(err)
		}
		if base != next {
			t.Fatalf("batch %d assigned base %d, want %d", i, base, next)
		}
		next += perBatch
	}

	res := s.fetchPartition("big", fetchPartReq{index: 0, fetchOffset: 0, maxBytes: 4 << 20})
	if res.errCode != errNone {
		t.Fatalf("fetch error %d", res.errCode)
	}
	if len(res.batch) < 4<<20-(70<<10) || len(res.batch) > 4<<20+(70<<10) {
		t.Fatalf("4MiB fetch returned %d bytes, want ~4MiB", len(res.batch))
	}
	sliced, err := ValidateAndSliceBatches(res.batch)
	if err != nil {
		t.Fatalf("response record set not parseable: %v", err)
	}
	if len(sliced) < 2 {
		t.Fatalf("only %d batch(es) in a 4MiB fetch; want many", len(sliced))
	}

	// A cap smaller than one batch still returns that batch.
	res = s.fetchPartition("big", fetchPartReq{index: 0, fetchOffset: 0, maxBytes: 100})
	if res.errCode != errNone {
		t.Fatalf("small fetch error %d", res.errCode)
	}
	sliced, err = ValidateAndSliceBatches(res.batch)
	if err != nil || len(sliced) != 1 {
		t.Fatalf("small fetch: %v, %d batches, want exactly 1", err, len(sliced))
	}
}
