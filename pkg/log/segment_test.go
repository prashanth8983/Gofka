package log

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func makeSegment(t *testing.T, dir string, baseOffset int64, maxSize int64) *Segment {
	t.Helper()
	path := filepath.Join(dir, fmt.Sprintf("%020d.log", baseOffset))
	s, err := NewSegment(path, &SegmentConfig{
		BaseOffset:         baseOffset,
		MaxSize:            maxSize,
		IndexIntervalBytes: 64, // small interval so indexing kicks in quickly during tests
	})
	if err != nil {
		t.Fatalf("NewSegment: %v", err)
	}
	return s
}

func TestSegment_AppendAndRead(t *testing.T) {
	dir := t.TempDir()
	s := makeSegment(t, dir, 0, 1<<20)
	defer s.Close()

	for i := 0; i < 100; i++ {
		msg := []byte(fmt.Sprintf("msg-%03d", i))
		off, err := s.Append(msg)
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		if off != int64(i) {
			t.Errorf("offset=%d, want %d", off, i)
		}
	}

	// Random-ish reads — exercise the index lookup path for offsets that
	// require a forward scan from a sparse index entry.
	for _, off := range []int64{0, 1, 37, 63, 64, 65, 99} {
		got, err := s.Read(off)
		if err != nil {
			t.Fatalf("Read(%d): %v", off, err)
		}
		want := fmt.Sprintf("msg-%03d", off)
		if string(got) != want {
			t.Errorf("Read(%d)=%q want %q", off, got, want)
		}
	}

	if s.NextOffset() != 100 {
		t.Errorf("NextOffset=%d, want 100", s.NextOffset())
	}
}

func TestSegment_RecoveryAfterClose(t *testing.T) {
	dir := t.TempDir()

	s := makeSegment(t, dir, 0, 1<<20)
	for i := 0; i < 50; i++ {
		if _, err := s.Append([]byte(fmt.Sprintf("msg-%03d", i))); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	sizeBeforeClose := s.Size()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify state was recovered from disk.
	s2 := makeSegment(t, dir, 0, 1<<20)
	defer s2.Close()

	if s2.NextOffset() != 50 {
		t.Errorf("NextOffset after reopen=%d, want 50", s2.NextOffset())
	}
	if s2.Size() != sizeBeforeClose {
		t.Errorf("Size after reopen=%d, want %d", s2.Size(), sizeBeforeClose)
	}

	got, err := s2.Read(42)
	if err != nil {
		t.Fatalf("Read(42): %v", err)
	}
	if string(got) != "msg-042" {
		t.Errorf("Read(42)=%q", got)
	}

	// New appends continue from the recovered nextOffset.
	newOff, err := s2.Append([]byte("after-restart"))
	if err != nil {
		t.Fatalf("Append after restart: %v", err)
	}
	if newOff != 50 {
		t.Errorf("post-restart append offset=%d, want 50", newOff)
	}
}

func TestSegment_RebuildIndexWhenMissing(t *testing.T) {
	dir := t.TempDir()

	s := makeSegment(t, dir, 0, 1<<20)
	for i := 0; i < 30; i++ {
		if _, err := s.Append([]byte(fmt.Sprintf("msg-%03d", i))); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	logPath := filepath.Join(dir, "00000000000000000000.log")
	idxPath := filepath.Join(dir, "00000000000000000000.index")
	s.Close()

	// Delete the index to force a rebuild on reopen.
	if err := os.Remove(idxPath); err != nil {
		t.Fatalf("remove index: %v", err)
	}

	s2 := makeSegment(t, dir, 0, 1<<20)
	defer s2.Close()

	if s2.NextOffset() != 30 {
		t.Errorf("NextOffset after index rebuild=%d, want 30", s2.NextOffset())
	}

	// Every previously-written message must still be readable.
	for i := int64(0); i < 30; i++ {
		got, err := s2.Read(i)
		if err != nil {
			t.Fatalf("Read(%d) after rebuild: %v", i, err)
		}
		want := fmt.Sprintf("msg-%03d", i)
		if string(got) != want {
			t.Errorf("Read(%d)=%q want %q", i, got, want)
		}
	}

	// Index file should have been recreated.
	if _, err := os.Stat(logPath); err != nil {
		t.Errorf("log file missing: %v", err)
	}
	if _, err := os.Stat(idxPath); err != nil {
		t.Errorf("index file not rebuilt: %v", err)
	}
}

func TestSegment_TruncatesCorruptTail(t *testing.T) {
	dir := t.TempDir()

	s := makeSegment(t, dir, 0, 1<<20)
	for i := 0; i < 10; i++ {
		if _, err := s.Append([]byte(fmt.Sprintf("msg-%03d", i))); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	logPath := filepath.Join(dir, "00000000000000000000.log")
	idxPath := filepath.Join(dir, "00000000000000000000.index")
	sizeBeforeCorruption := s.Size()
	s.Close()

	// Remove the index too — simulates a crash where neither was flushed.
	_ = os.Remove(idxPath)

	// Corrupt the tail: append a 4-byte length prefix claiming 9999 bytes
	// of payload, without writing the payload. This is the classic partial
	// write we want recovery to handle.
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], 9999)
	if _, err := f.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s2 := makeSegment(t, dir, 0, 1<<20)
	defer s2.Close()

	if s2.Size() != sizeBeforeCorruption {
		t.Errorf("Size after recovery=%d, want %d (corrupt tail should be truncated)",
			s2.Size(), sizeBeforeCorruption)
	}
	if s2.NextOffset() != 10 {
		t.Errorf("NextOffset after recovery=%d, want 10", s2.NextOffset())
	}

	// All good records must still be readable.
	for i := int64(0); i < 10; i++ {
		if _, err := s2.Read(i); err != nil {
			t.Errorf("Read(%d) after truncation: %v", i, err)
		}
	}

	// Subsequent appends continue from offset 10.
	off, err := s2.Append([]byte("after-recovery"))
	if err != nil {
		t.Fatalf("Append after recovery: %v", err)
	}
	if off != 10 {
		t.Errorf("post-recovery append offset=%d, want 10", off)
	}
}

func TestSegment_TruncatesPartialLengthPrefix(t *testing.T) {
	dir := t.TempDir()

	s := makeSegment(t, dir, 0, 1<<20)
	for i := 0; i < 5; i++ {
		if _, err := s.Append([]byte("abc")); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	logPath := filepath.Join(dir, "00000000000000000000.log")
	idxPath := filepath.Join(dir, "00000000000000000000.index")
	sizeBeforeCorruption := s.Size()
	s.Close()

	_ = os.Remove(idxPath)

	// Append 2 bytes — not even a complete length prefix.
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0, 0}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s2 := makeSegment(t, dir, 0, 1<<20)
	defer s2.Close()

	if s2.Size() != sizeBeforeCorruption {
		t.Errorf("Size=%d, want %d", s2.Size(), sizeBeforeCorruption)
	}
	if s2.NextOffset() != 5 {
		t.Errorf("NextOffset=%d, want 5", s2.NextOffset())
	}
}

func TestSegment_FindFileOffsetUsesIndex(t *testing.T) {
	dir := t.TempDir()
	// Very small interval so every few records triggers a new index entry.
	path := filepath.Join(dir, "00000000000000000000.log")
	s, err := NewSegment(path, &SegmentConfig{
		BaseOffset:         0,
		MaxSize:            1 << 20,
		IndexIntervalBytes: 20,
	})
	if err != nil {
		t.Fatalf("NewSegment: %v", err)
	}
	defer s.Close()

	for i := 0; i < 200; i++ {
		if _, err := s.Append([]byte(fmt.Sprintf("m%03d", i))); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}

	// With a small interval, the index will have many entries — any random
	// read must still return the right message.
	for _, off := range []int64{0, 1, 7, 50, 99, 128, 199} {
		got, err := s.Read(off)
		if err != nil {
			t.Fatalf("Read(%d): %v", off, err)
		}
		want := fmt.Sprintf("m%03d", off)
		if string(got) != want {
			t.Errorf("Read(%d)=%q want %q", off, got, want)
		}
	}
}

func TestSegment_OutOfRangeRead(t *testing.T) {
	dir := t.TempDir()
	s := makeSegment(t, dir, 100, 1<<20)
	defer s.Close()

	if _, err := s.Append([]byte("hello")); err != nil {
		t.Fatal(err)
	}

	// Below baseOffset.
	if _, err := s.Read(50); err == nil {
		t.Error("Read below baseOffset should error")
	}
	// At nextOffset (not yet written).
	if _, err := s.Read(101); err == nil {
		t.Error("Read at nextOffset should error")
	}
}

func TestSegment_Delete(t *testing.T) {
	dir := t.TempDir()
	s := makeSegment(t, dir, 0, 1<<20)

	if _, err := s.Append([]byte("hi")); err != nil {
		t.Fatal(err)
	}

	logPath := filepath.Join(dir, "00000000000000000000.log")
	idxPath := filepath.Join(dir, "00000000000000000000.index")

	if _, err := os.Stat(logPath); err != nil {
		t.Fatalf("log file missing: %v", err)
	}
	if _, err := os.Stat(idxPath); err != nil {
		t.Fatalf("index file missing: %v", err)
	}

	if err := s.Delete(); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if _, err := os.Stat(logPath); !os.IsNotExist(err) {
		t.Errorf("log file should be removed; err=%v", err)
	}
	if _, err := os.Stat(idxPath); !os.IsNotExist(err) {
		t.Errorf("index file should be removed; err=%v", err)
	}
}

func TestLog_TruncateTo(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir)
	if err != nil {
		t.Fatalf("NewLog: %v", err)
	}
	defer l.Close()

	for i := 0; i < 10; i++ {
		if _, err := l.Append([]byte(fmt.Sprintf("msg-%03d", i))); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}

	// Truncate the divergent tail: records 6..9 are discarded.
	if err := l.TruncateTo(6); err != nil {
		t.Fatalf("TruncateTo: %v", err)
	}
	if leo := l.GetLogEndOffset(); leo != 6 {
		t.Errorf("LEO after truncation=%d, want 6", leo)
	}
	if _, err := l.Read(6); err == nil {
		t.Error("reading truncated offset should fail")
	}
	for i := int64(0); i < 6; i++ {
		got, err := l.Read(i)
		if err != nil {
			t.Fatalf("Read(%d): %v", i, err)
		}
		if string(got) != fmt.Sprintf("msg-%03d", i) {
			t.Errorf("Read(%d)=%q", i, got)
		}
	}

	// New appends continue from the truncation point.
	off, err := l.Append([]byte("new"))
	if err != nil {
		t.Fatalf("Append after truncation: %v", err)
	}
	if off != 6 {
		t.Errorf("append offset after truncation=%d, want 6", off)
	}
}

func TestSegment_RefusesPreEnvelopeFormat(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "00000000000000000000.log")

	// Write a v0-format record: [len][raw payload], no envelope magic.
	payload := []byte("old-format-message")
	buf := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(buf[:4], uint32(len(payload)))
	copy(buf[4:], payload)
	if err := os.WriteFile(logPath, buf, 0644); err != nil {
		t.Fatal(err)
	}

	_, err := NewSegment(logPath, &SegmentConfig{BaseOffset: 0, MaxSize: 1 << 20})
	if err == nil {
		t.Fatal("opening a pre-envelope segment should fail, not truncate it")
	}
	if !errors.Is(err, ErrIncompatibleFormat) {
		t.Errorf("err=%v, want ErrIncompatibleFormat", err)
	}

	// The data must be untouched.
	data, rerr := os.ReadFile(logPath)
	if rerr != nil || len(data) != len(buf) {
		t.Errorf("old-format file was modified: len=%d want %d", len(data), len(buf))
	}
}
