package log

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// --- encode/decode -----------------------------------------------------------

func TestBatchEncodeDecodeRoundTrip(t *testing.T) {
	payload := []byte("opaque-batch-payload-bytes")

	cases := []struct {
		name  string
		attrs byte
	}{
		{"zero-attrs", 0},
		{"gzip-codec", CodecGzip},
		{"lz4-codec", CodecLZ4},
		{"control", AttrsWithControl(0)},
		{"control+snappy", AttrsWithControl(AttrsWithCodec(0, CodecSnappy))},
		{"batch-bit-already-set", AttrsWithBatch(0)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := EncodeBatchRecord(42, 7, tc.attrs, payload)

			attrs, err := PeekAttrs(env)
			if err != nil {
				t.Fatalf("PeekAttrs failed: %v", err)
			}
			if !IsBatch(attrs) {
				t.Fatal("expected batch bit set in encoded attrs")
			}
			if CodecFromAttrs(attrs) != CodecFromAttrs(tc.attrs) {
				t.Errorf("codec bits not preserved: got 0x%02x want 0x%02x", CodecFromAttrs(attrs), CodecFromAttrs(tc.attrs))
			}
			if IsControl(attrs) != IsControl(tc.attrs) {
				t.Error("control bit not preserved")
			}

			base, count, gotAttrs, gotPayload, err := DecodeBatchHeader(env)
			if err != nil {
				t.Fatalf("DecodeBatchHeader failed: %v", err)
			}
			if base != 42 || count != 7 {
				t.Errorf("got base=%d count=%d, want 42/7", base, count)
			}
			if gotAttrs != AttrsWithBatch(tc.attrs) {
				t.Errorf("attrs mismatch: got 0x%02x want 0x%02x", gotAttrs, AttrsWithBatch(tc.attrs))
			}
			if !bytes.Equal(gotPayload, payload) {
				t.Errorf("payload mismatch: %q != %q", gotPayload, payload)
			}
		})
	}
}

func TestBatchEncodeEmptyPayload(t *testing.T) {
	env := EncodeBatchRecord(0, 1, 0, nil)
	base, count, _, payload, err := DecodeBatchHeader(env)
	if err != nil {
		t.Fatalf("DecodeBatchHeader failed: %v", err)
	}
	if base != 0 || count != 1 || len(payload) != 0 {
		t.Errorf("got base=%d count=%d len(payload)=%d", base, count, len(payload))
	}
}

func TestDecodeRecordOnBatchEnvelopeErrors(t *testing.T) {
	env := EncodeBatchRecord(5, 3, CodecGzip, []byte("payload"))

	if _, _, _, err := DecodeRecord(env); !errors.Is(err, ErrBatchEnvelope) {
		t.Errorf("DecodeRecord on batch: got %v, want ErrBatchEnvelope", err)
	}
	if _, _, _, _, err := DecodeRecordWithAttrs(env); !errors.Is(err, ErrBatchEnvelope) {
		t.Errorf("DecodeRecordWithAttrs on batch: got %v, want ErrBatchEnvelope", err)
	}
}

func TestDecodeBatchHeaderErrors(t *testing.T) {
	// Plain (non-batch) envelope.
	plain := EncodeRecord(3, []byte("k"), []byte("v"))
	if _, _, _, _, err := DecodeBatchHeader(plain); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("DecodeBatchHeader on plain record: got %v, want ErrInvalidRecord", err)
	}

	// Too short.
	if _, _, _, _, err := DecodeBatchHeader([]byte{RecordMagic, batchMask}); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("DecodeBatchHeader on short buffer: got %v, want ErrInvalidRecord", err)
	}

	// Bad magic.
	bad := EncodeBatchRecord(0, 1, 0, nil)
	bad[0] = 0x00
	if _, _, _, _, err := DecodeBatchHeader(bad); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("DecodeBatchHeader on bad magic: got %v, want ErrInvalidRecord", err)
	}

	// Zero count.
	zero := EncodeBatchRecord(0, 1, 0, nil)
	binary.BigEndian.PutUint32(zero[10:14], 0)
	if _, _, _, _, err := DecodeBatchHeader(zero); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("DecodeBatchHeader on zero count: got %v, want ErrInvalidRecord", err)
	}

	// Count out of int32 range (e.g. the nil-key sentinel).
	huge := EncodeBatchRecord(0, 1, 0, nil)
	binary.BigEndian.PutUint32(huge[10:14], nilKeyLen)
	if _, _, _, _, err := DecodeBatchHeader(huge); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("DecodeBatchHeader on huge count: got %v, want ErrInvalidRecord", err)
	}
}

func TestPeekAttrs(t *testing.T) {
	plain := EncodeRecordWithAttrs(1, nil, []byte("v"), CodecSnappy)
	attrs, err := PeekAttrs(plain)
	if err != nil {
		t.Fatalf("PeekAttrs failed: %v", err)
	}
	if IsBatch(attrs) || CodecFromAttrs(attrs) != CodecSnappy {
		t.Errorf("unexpected attrs 0x%02x", attrs)
	}

	if _, err := PeekAttrs([]byte{1, 2, 3}); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("PeekAttrs on short buffer: got %v, want ErrInvalidRecord", err)
	}
	notMagic := EncodeRecord(0, nil, []byte("v"))
	notMagic[0] = 0x12
	if _, err := PeekAttrs(notMagic); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("PeekAttrs on bad magic: got %v, want ErrInvalidRecord", err)
	}
}

// --- append offset math ------------------------------------------------------

func TestLogAppendBatchOffsetMath(t *testing.T) {
	l, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	// plain(0), batch[1,4), plain(4), batch[5,10), plain(10)
	if off, err := l.Append([]byte("plain-0")); err != nil || off != 0 {
		t.Fatalf("Append: off=%d err=%v", off, err)
	}
	if base, err := l.AppendBatch(3, 0, []byte("batch-a")); err != nil || base != 1 {
		t.Fatalf("AppendBatch: base=%d err=%v", base, err)
	}
	if leo := l.GetLogEndOffset(); leo != 4 {
		t.Fatalf("LEO after batch of 3: got %d, want 4", leo)
	}
	if off, err := l.Append([]byte("plain-4")); err != nil || off != 4 {
		t.Fatalf("Append: off=%d err=%v", off, err)
	}
	if base, err := l.AppendBatch(5, 0, []byte("batch-b")); err != nil || base != 5 {
		t.Fatalf("AppendBatch: base=%d err=%v", base, err)
	}
	if off, err := l.Append([]byte("plain-10")); err != nil || off != 10 {
		t.Fatalf("Append: off=%d err=%v", off, err)
	}
	if leo := l.GetLogEndOffset(); leo != 11 {
		t.Fatalf("final LEO: got %d, want 11", leo)
	}

	// Embedded offsets and spans, verbatim via ReadBatch.
	envs, next, err := l.ReadBatch(0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if next != 11 {
		t.Errorf("ReadBatch next: got %d, want 11", next)
	}
	wantHeaders := []struct {
		base  int64
		span  int64
		batch bool
	}{{0, 1, false}, {1, 3, true}, {4, 1, false}, {5, 5, true}, {10, 1, false}}
	if len(envs) != len(wantHeaders) {
		t.Fatalf("got %d envelopes, want %d", len(envs), len(wantHeaders))
	}
	for i, w := range wantHeaders {
		base, span, attrs, err := envelopeHeader(envs[i])
		if err != nil {
			t.Fatalf("envelope %d header: %v", i, err)
		}
		if base != w.base || span != w.span || IsBatch(attrs) != w.batch {
			t.Errorf("envelope %d: base=%d span=%d batch=%v, want %+v", i, base, span, IsBatch(attrs), w)
		}
	}
}

func TestLogReadAroundBatch(t *testing.T) {
	l, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	// plain(0), batch[1,5), plain(5)
	if _, err := l.Append([]byte("plain-0")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.AppendBatch(4, 0, []byte("batch-payload")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]byte("plain-5")); err != nil {
		t.Fatal(err)
	}

	// Before the batch: normal read.
	if v, err := l.Read(0); err != nil || string(v) != "plain-0" {
		t.Errorf("Read(0): %q, %v", v, err)
	}
	// Batch base and inside: ErrInsideBatch — single reads never explode batches.
	for _, off := range []int64{1, 2, 4} {
		if _, err := l.Read(off); !errors.Is(err, ErrInsideBatch) {
			t.Errorf("Read(%d): got %v, want ErrInsideBatch", off, err)
		}
		if _, _, err := l.ReadRecord(off); !errors.Is(err, ErrInsideBatch) {
			t.Errorf("ReadRecord(%d): got %v, want ErrInsideBatch", off, err)
		}
	}
	// After the batch: normal read.
	if v, err := l.Read(5); err != nil || string(v) != "plain-5" {
		t.Errorf("Read(5): %q, %v", v, err)
	}
	// Past the LEO: error.
	if _, err := l.Read(6); err == nil {
		t.Error("Read(6) past LEO: expected error")
	}

	// ReadBatch from inside the batch returns the WHOLE batch envelope first.
	envs, next, err := l.ReadBatch(3, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(envs) != 2 {
		t.Fatalf("ReadBatch(3): got %d envelopes, want 2 (batch + plain)", len(envs))
	}
	base, count, _, payload, err := DecodeBatchHeader(envs[0])
	if err != nil {
		t.Fatalf("first envelope is not a batch: %v", err)
	}
	if base != 1 || count != 4 || string(payload) != "batch-payload" {
		t.Errorf("batch envelope: base=%d count=%d payload=%q", base, count, payload)
	}
	if next != 6 {
		t.Errorf("ReadBatch next: got %d, want 6", next)
	}

	// ReadValues must refuse logs containing batch envelopes.
	if _, _, err := l.ReadValues(0, 1<<20); err == nil || !strings.Contains(err.Error(), "ReadEnvelopesFrom") {
		t.Errorf("ReadValues over batch log: got %v, want error mentioning ReadEnvelopesFrom", err)
	}
}

func TestReadEnvelopesFrom(t *testing.T) {
	l, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if _, err := l.AppendKeyed([]byte("k0"), []byte("v0")); err != nil { // 0
		t.Fatal(err)
	}
	if _, err := l.AppendBatch(3, CodecGzip, []byte("batch-1")); err != nil { // [1,4)
		t.Fatal(err)
	}
	if _, err := l.Append([]byte("v4")); err != nil { // 4
		t.Fatal(err)
	}

	// Start mid-batch: containing batch envelope first.
	envs, next, err := l.ReadEnvelopesFrom(2, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if next != 5 {
		t.Errorf("next: got %d, want 5", next)
	}
	if len(envs) != 2 {
		t.Fatalf("got %d envelopes, want 2", len(envs))
	}
	b := envs[0]
	if b.BaseOffset != 1 || b.Count != 3 || !IsBatch(b.Attrs) || string(b.Value) != "batch-1" || b.Key != nil {
		t.Errorf("batch Envelope: %+v", b)
	}
	if CodecFromAttrs(b.Attrs) != CodecGzip {
		t.Errorf("batch codec: got %d, want gzip", CodecFromAttrs(b.Attrs))
	}
	if base, count, _, _, err := DecodeBatchHeader(b.Raw); err != nil || base != 1 || count != 3 {
		t.Errorf("batch Raw not a verbatim batch envelope: base=%d count=%d err=%v", base, count, err)
	}
	p := envs[1]
	if p.BaseOffset != 4 || p.Count != 1 || IsBatch(p.Attrs) || string(p.Value) != "v4" {
		t.Errorf("plain Envelope: %+v", p)
	}

	// From 0: all three, plain records carry keys.
	envs, next, err = l.ReadEnvelopesFrom(0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(envs) != 3 || next != 5 {
		t.Fatalf("from 0: %d envelopes, next %d", len(envs), next)
	}
	if string(envs[0].Key) != "k0" || string(envs[0].Value) != "v0" || envs[0].Count != 1 {
		t.Errorf("plain keyed Envelope: %+v", envs[0])
	}
}

// --- replication via AppendEnvelope ------------------------------------------

func TestAppendEnvelopeBatchReplication(t *testing.T) {
	leader, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	follower, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()

	if _, err := leader.Append([]byte("p0")); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.AppendBatch(4, 0, []byte("batch-a")); err != nil { // [1,5)
		t.Fatal(err)
	}
	if _, err := leader.AppendKeyed([]byte("k"), []byte("p5")); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.AppendBatch(2, 0, []byte("batch-b")); err != nil { // [6,8)
		t.Fatal(err)
	}

	// Mirror envelope-by-envelope.
	offset := int64(0)
	for offset < leader.GetLogEndOffset() {
		envs, next, err := leader.ReadBatch(offset, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		for _, env := range envs {
			if _, err := follower.AppendEnvelope(env); err != nil {
				t.Fatalf("follower AppendEnvelope: %v", err)
			}
		}
		offset = next
	}
	if got, want := follower.GetLogEndOffset(), leader.GetLogEndOffset(); got != want {
		t.Fatalf("follower LEO %d != leader LEO %d", got, want)
	}

	// Contiguity validation: base ahead of LEO.
	ahead := EncodeBatchRecord(follower.GetLogEndOffset()+1, 2, 0, []byte("x"))
	if _, err := follower.AppendEnvelope(ahead); err == nil || !strings.Contains(err.Error(), "ahead") {
		t.Errorf("ahead batch envelope: got %v", err)
	}
	// Base behind LEO, including a base INSIDE a previously appended batch.
	insideBatch := EncodeBatchRecord(2, 2, 0, []byte("x")) // inside batch-a's [1,5)
	if _, err := follower.AppendEnvelope(insideBatch); err == nil || !strings.Contains(err.Error(), "behind") {
		t.Errorf("inside-batch base envelope: got %v", err)
	}
	// Exactly at LEO succeeds and advances by count.
	leo := follower.GetLogEndOffset()
	good := EncodeBatchRecord(leo, 3, 0, []byte("y"))
	if base, err := follower.AppendEnvelope(good); err != nil || base != leo {
		t.Fatalf("at-LEO batch envelope: base=%d err=%v", base, err)
	}
	if got := follower.GetLogEndOffset(); got != leo+3 {
		t.Errorf("LEO after replicated batch: got %d, want %d", got, leo+3)
	}
}

// --- recovery ----------------------------------------------------------------

func TestRecoveryWithMixedBatchRecords(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]byte("p0")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.AppendBatch(5, 0, []byte("batch")); err != nil { // [1,6)
		t.Fatal(err)
	}
	if _, err := l.Append([]byte("p6")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.AppendBatch(2, 0, []byte("tail-batch")); err != nil { // [7,9)
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: nextOffset derives from the LAST record's base + count.
	l2, err := NewLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()
	if leo := l2.GetLogEndOffset(); leo != 9 {
		t.Fatalf("recovered LEO: got %d, want 9", leo)
	}
	if off, err := l2.Append([]byte("p9")); err != nil || off != 9 {
		t.Fatalf("append after recovery: off=%d err=%v", off, err)
	}
	if v, err := l2.Read(6); err != nil || string(v) != "p6" {
		t.Errorf("Read(6) after recovery: %q, %v", v, err)
	}
	if _, err := l2.Read(8); !errors.Is(err, ErrInsideBatch) {
		t.Errorf("Read(8) after recovery: got %v, want ErrInsideBatch", err)
	}
}

func TestSegmentRecoveryTruncatesTornBatchTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000000000000000000.log")

	s, err := NewSegment(path, &SegmentConfig{BaseOffset: 0, MaxSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendBatch(3, 0, []byte("whole-batch")); err != nil { // [0,3)
		t.Fatal(err)
	}
	sizeBefore := s.Size()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Append a torn batch frame: full length prefix, half the envelope.
	torn := EncodeBatchRecord(3, 4, 0, []byte("torn-batch-payload"))
	frame := make([]byte, 4+len(torn))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(torn)))
	copy(frame[4:], torn)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(frame[:len(frame)-7]); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s2, err := NewSegment(path, &SegmentConfig{BaseOffset: 0, MaxSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if got := s2.NextOffset(); got != 3 {
		t.Errorf("nextOffset after torn-batch recovery: got %d, want 3", got)
	}
	if got := s2.Size(); got != sizeBefore {
		t.Errorf("size after torn-batch recovery: got %d, want %d", got, sizeBefore)
	}
	// The whole torn batch is gone; appends continue at offset 3.
	if base, err := s2.AppendBatch(2, 0, []byte("next")); err != nil || base != 3 {
		t.Errorf("append after recovery: base=%d err=%v", base, err)
	}
}

func TestSegmentBatchRecoveryWithPreallocatedPadding(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000000000000000000.log")
	cfg := &SegmentConfig{BaseOffset: 0, MaxSize: 64 * 1024, Preallocate: true}

	s, err := NewSegment(path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendBatch(10, 0, []byte("padded-batch")); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	// Close WITHOUT trimming by closing the raw handles via a fresh open on
	// the still-preallocated file: simulate a crash by simply reopening the
	// file path while padding is still present.
	info, _ := os.Stat(path)
	if info.Size() != cfg.MaxSize {
		t.Fatalf("expected preallocated file of %d bytes, got %d", cfg.MaxSize, info.Size())
	}

	s2, err := NewSegment(path, cfg)
	if err != nil {
		t.Fatalf("recovery over preallocated padding failed: %v", err)
	}
	if got := s2.NextOffset(); got != 10 {
		t.Errorf("nextOffset: got %d, want 10", got)
	}
	s2.Close()
	s.Close()
}

// --- lookup via index --------------------------------------------------------

func TestSegmentBatchLookupViaIndex(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000000000000000100.log")
	// IndexIntervalBytes of 1 forces an index entry per record.
	s, err := NewSegment(path, &SegmentConfig{BaseOffset: 100, MaxSize: 1 << 20, IndexIntervalBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 50 batches of 4 records each starting at offset 100.
	for i := 0; i < 50; i++ {
		base, err := s.AppendBatch(4, 0, []byte(fmt.Sprintf("batch-%02d", i)))
		if err != nil {
			t.Fatal(err)
		}
		if want := int64(100 + i*4); base != want {
			t.Fatalf("batch %d base: got %d, want %d", i, base, want)
		}
	}
	if got := s.NextOffset(); got != 300 {
		t.Fatalf("nextOffset: got %d, want 300", got)
	}
	if s.index.Len() < 25 {
		t.Fatalf("expected dense index, got %d entries", s.index.Len())
	}

	// Every logical offset maps to its containing batch envelope.
	for off := int64(100); off < 300; off++ {
		env, err := s.ReadEnvelope(off)
		if err != nil {
			t.Fatalf("ReadEnvelope(%d): %v", off, err)
		}
		base, count, _, payload, err := DecodeBatchHeader(env)
		if err != nil {
			t.Fatalf("ReadEnvelope(%d) not a batch: %v", off, err)
		}
		wantBase := 100 + (off-100)/4*4
		if base != wantBase || count != 4 {
			t.Fatalf("ReadEnvelope(%d): base=%d count=%d, want base=%d count=4", off, base, count, wantBase)
		}
		wantPayload := fmt.Sprintf("batch-%02d", (off-100)/4)
		if string(payload) != wantPayload {
			t.Fatalf("ReadEnvelope(%d): payload %q, want %q", off, payload, wantPayload)
		}
	}

	// Single-record reads inside batches fail with ErrInsideBatch.
	if _, _, err := s.ReadRecord(150); !errors.Is(err, ErrInsideBatch) {
		t.Errorf("ReadRecord(150): got %v, want ErrInsideBatch", err)
	}
}

// --- truncation --------------------------------------------------------------

func TestLogTruncateToMidBatch(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if _, err := l.Append([]byte("p0")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.AppendBatch(4, 0, []byte("batch")); err != nil { // [1,5)
		t.Fatal(err)
	}
	if _, err := l.Append([]byte("p5")); err != nil {
		t.Fatal(err)
	}

	// Epoch history straddling the batch.
	if err := l.RecordEpochStart(1, 0); err != nil {
		t.Fatal(err)
	}
	if err := l.RecordEpochStart(2, 3); err != nil { // starts inside the batch
		t.Fatal(err)
	}
	if err := l.RecordEpochStart(3, 5); err != nil {
		t.Fatal(err)
	}

	// Truncate INSIDE the batch: the whole batch goes; LEO lands on its base.
	if err := l.TruncateTo(3); err != nil {
		t.Fatal(err)
	}
	if leo := l.GetLogEndOffset(); leo != 1 {
		t.Fatalf("LEO after mid-batch truncation: got %d, want 1 (batch base)", leo)
	}
	if v, err := l.Read(0); err != nil || string(v) != "p0" {
		t.Errorf("Read(0) after truncation: %q, %v", v, err)
	}

	// Epoch entries from the EFFECTIVE truncation point (1) are pruned.
	entries := l.EpochEntries()
	if len(entries) != 1 || entries[0].Epoch != 1 || entries[0].StartOffset != 0 {
		t.Errorf("epoch entries after mid-batch truncation: %+v, want only {1,0}", entries)
	}

	// Appends continue from the batch base.
	if off, err := l.Append([]byte("new-1")); err != nil || off != 1 {
		t.Errorf("append after truncation: off=%d err=%v", off, err)
	}
}

func TestLogTruncateToBatchBase(t *testing.T) {
	l, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if _, err := l.Append([]byte("p0")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.AppendBatch(4, 0, []byte("batch")); err != nil { // [1,5)
		t.Fatal(err)
	}
	if err := l.TruncateTo(1); err != nil { // exactly the batch base
		t.Fatal(err)
	}
	if leo := l.GetLogEndOffset(); leo != 1 {
		t.Fatalf("LEO after base truncation: got %d, want 1", leo)
	}
}

// --- policy guards -----------------------------------------------------------

func TestAppendBatchRejectedOnCompactedLog(t *testing.T) {
	cfg := DefaultLogConfig()
	cfg.CleanupPolicy = CleanupPolicyCompact
	l, err := NewLogWithConfig(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if _, err := l.AppendBatch(3, 0, []byte("x")); err == nil || !strings.Contains(err.Error(), "compact") {
		t.Errorf("AppendBatch on compacted log: got %v, want compact-policy error", err)
	}
	env := EncodeBatchRecord(0, 3, 0, []byte("x"))
	if _, err := l.AppendEnvelope(env); err == nil || !strings.Contains(err.Error(), "compact") {
		t.Errorf("AppendEnvelope(batch) on compacted log: got %v, want compact-policy error", err)
	}
}

func TestAppendBatchInvalidCount(t *testing.T) {
	l, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for _, c := range []int32{0, -1} {
		if _, err := l.AppendBatch(c, 0, []byte("x")); err == nil {
			t.Errorf("AppendBatch(count=%d): expected error", c)
		}
	}
}

func TestAppendKeyedWithAttrsRejectsBatchBit(t *testing.T) {
	l, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if _, err := l.AppendKeyedWithAttrs([]byte("k"), []byte("v"), AttrsWithBatch(0)); err == nil {
		t.Error("AppendKeyedWithAttrs with batch bit: expected error")
	}
}

func TestCompactRejectsLogsWithBatchRecords(t *testing.T) {
	dir := t.TempDir()

	// Write batches under the delete policy with tiny segments so there are
	// at least two segments (Compact ignores the active one).
	cfg := DefaultLogConfig()
	cfg.SegmentMaxBytes = 64
	cfg.PreallocateSegments = false
	l, err := NewLogWithConfig(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		if _, err := l.AppendBatch(3, 0, []byte(fmt.Sprintf("batch-payload-%02d-xxxxxxxxxxxxxxxx", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen with the compact policy (e.g. a topic config change).
	cfg2 := DefaultLogConfig()
	cfg2.SegmentMaxBytes = 64
	cfg2.PreallocateSegments = false
	cfg2.CleanupPolicy = CleanupPolicyCompact
	l2, err := NewLogWithConfig(dir, cfg2)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.Close()

	err = l2.Compact()
	if err == nil || !strings.Contains(err.Error(), "batch") {
		t.Errorf("Compact over batch records: got %v, want error mentioning batch records", err)
	}
}

func TestFlushPolicyCountsBatchRecords(t *testing.T) {
	cfg := DefaultLogConfig()
	cfg.FlushEveryMessages = 10
	l, err := NewLogWithConfig(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	if _, err := l.AppendBatch(5, 0, []byte("x")); err != nil {
		t.Fatal(err)
	}
	l.mu.RLock()
	afterFirst := l.appendsSinceFlush
	l.mu.RUnlock()
	if afterFirst != 5 {
		t.Errorf("appendsSinceFlush after batch of 5: got %d, want 5", afterFirst)
	}

	if _, err := l.AppendBatch(5, 0, []byte("y")); err != nil {
		t.Fatal(err)
	}
	l.mu.RLock()
	afterSecond := l.appendsSinceFlush
	l.mu.RUnlock()
	if afterSecond != 0 {
		t.Errorf("appendsSinceFlush after crossing FlushEveryMessages: got %d, want 0 (flushed)", afterSecond)
	}
}

// --- tiered storage ----------------------------------------------------------

func TestTieredBatchRoundTrip(t *testing.T) {
	root := t.TempDir()
	l, remote, logDir := newTieredTestLog(t, root, nil)
	defer l.Close()

	// Several batches, sized so the tiny segments roll a few times.
	const batches = 8
	for i := 0; i < batches; i++ {
		base, err := l.AppendBatch(3, 0, []byte(fmt.Sprintf("tiered-batch-%02d-%s", i, strings.Repeat("x", 40))))
		if err != nil {
			t.Fatal(err)
		}
		if want := int64(i * 3); base != want {
			t.Fatalf("batch %d base: got %d, want %d", i, base, want)
		}
	}
	leo := l.GetLogEndOffset()
	if leo != batches*3 {
		t.Fatalf("LEO: got %d, want %d", leo, batches*3)
	}

	// Upload closed segments and evict their local copies.
	l.TierAndApplyRetention()

	infos, err := remote.ListSegments(partitionDirFor(logDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) == 0 {
		t.Fatal("expected uploaded remote segments")
	}
	// Remote metadata must be span-aware: contiguous, batch-aligned offsets.
	if infos[0].BaseOffset != 0 {
		t.Errorf("first remote base: got %d, want 0", infos[0].BaseOffset)
	}
	for i, info := range infos {
		if info.NextOffset%3 != 0 || info.BaseOffset%3 != 0 {
			t.Errorf("remote segment %d not batch-aligned: [%d,%d)", i, info.BaseOffset, info.NextOffset)
		}
		if i > 0 && info.BaseOffset != infos[i-1].NextOffset {
			t.Errorf("remote segments not contiguous at %d", i)
		}
	}
	if got := localLogFiles(t, logDir); got != 1 {
		t.Fatalf("expected only the active segment locally, got %d", got)
	}

	// Read everything back across the remote/local boundary as envelopes.
	var got []string
	offset := int64(0)
	for offset < leo {
		envs, next, err := l.ReadEnvelopesFrom(offset, 256)
		if err != nil {
			t.Fatalf("ReadEnvelopesFrom(%d): %v", offset, err)
		}
		if next <= offset {
			t.Fatalf("no progress at %d", offset)
		}
		for _, e := range envs {
			if !IsBatch(e.Attrs) || e.Count != 3 {
				t.Fatalf("unexpected envelope: %+v", e)
			}
			got = append(got, string(e.Value))
		}
		offset = next
	}
	if len(got) != batches {
		t.Fatalf("read %d batches, want %d", len(got), batches)
	}
	for i, payload := range got {
		if !strings.HasPrefix(payload, fmt.Sprintf("tiered-batch-%02d-", i)) {
			t.Errorf("batch %d payload: %q", i, payload)
		}
	}

	// Mid-batch start on an evicted (remote) batch returns the containing batch.
	envs, _, err := l.ReadEnvelopesFrom(1, 64)
	if err != nil {
		t.Fatalf("ReadEnvelopesFrom(1) from remote: %v", err)
	}
	if len(envs) == 0 || envs[0].BaseOffset != 0 || envs[0].Count != 3 {
		t.Fatalf("mid-batch remote read: %+v", envs)
	}
}
