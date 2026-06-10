package log

import (
	"os"
	"path/filepath"
	"testing"
)

func TestIndex_EmptyLookup(t *testing.T) {
	dir := t.TempDir()
	idx, err := NewIndex(filepath.Join(dir, "0.index"), 0, 4096)
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	defer idx.Close()

	if _, found := idx.Lookup(0); found {
		t.Error("empty index should report not found")
	}
	if idx.Len() != 0 {
		t.Errorf("empty index Len=%d", idx.Len())
	}
}

func TestIndex_FirstEntryAlwaysWritten(t *testing.T) {
	dir := t.TempDir()
	idx, err := NewIndex(filepath.Join(dir, "0.index"), 0, 4096)
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	defer idx.Close()

	// Even a tiny first record (well under the interval) must produce an entry.
	if err := idx.MaybeAppend(0, 0, 10); err != nil {
		t.Fatalf("MaybeAppend first: %v", err)
	}
	if idx.Len() != 1 {
		t.Fatalf("expected 1 entry after first append, got %d", idx.Len())
	}

	pos, found := idx.Lookup(0)
	if !found || pos != 0 {
		t.Errorf("Lookup(0): pos=%d found=%v, want 0,true", pos, found)
	}
}

func TestIndex_SparseInterval(t *testing.T) {
	dir := t.TempDir()
	idx, err := NewIndex(filepath.Join(dir, "0.index"), 0, 100)
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	defer idx.Close()

	// First append is always indexed. Then sub-interval appends should be
	// ignored until the cumulative bytes cross 100.
	//
	// Record 0 at pos 0, 30 bytes. First entry: (0, 0).
	// Record 1 at pos 30, 30 bytes. 30 < 100 → no entry.
	// Record 2 at pos 60, 30 bytes. 60 < 100 → no entry.
	// Record 3 at pos 90, 30 bytes. 90 < 100 → no entry.
	// Record 4 at pos 120, 30 bytes. 120 ≥ 100 → new entry (4, 120), reset.
	//
	// NOTE: MaybeAppend resets only when it writes, so the fourth record
	// is what pushes us past the threshold and gets indexed.
	appends := []struct {
		rel, pos uint32
		size     int64
	}{
		{0, 0, 30},
		{1, 30, 30},
		{2, 60, 30},
		{3, 90, 30},
		{4, 120, 30},
		{5, 150, 30},
		{6, 180, 30},
		{7, 210, 30},
	}
	for _, a := range appends {
		if err := idx.MaybeAppend(a.rel, a.pos, a.size); err != nil {
			t.Fatalf("MaybeAppend(%d): %v", a.rel, err)
		}
	}

	// At minimum we must have the first entry and one more past the
	// interval boundary.
	if idx.Len() < 2 {
		t.Fatalf("expected >=2 entries, got %d", idx.Len())
	}

	// Lookup for an offset between entries must return the preceding
	// entry's file position.
	pos, found := idx.Lookup(6)
	if !found {
		t.Fatal("Lookup(6) not found")
	}
	if pos < 0 || pos > 180 {
		t.Errorf("Lookup(6)=%d, expected <= 180 (actual record position)", pos)
	}
}

func TestIndex_PersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "0.index")

	idx1, err := NewIndex(path, 0, 50)
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	for i := uint32(0); i < 5; i++ {
		if err := idx1.MaybeAppend(i, i*60, 60); err != nil {
			t.Fatalf("MaybeAppend: %v", err)
		}
	}
	origLen := idx1.Len()
	if err := idx1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	idx2, err := NewIndex(path, 0, 50)
	if err != nil {
		t.Fatalf("NewIndex reopen: %v", err)
	}
	defer idx2.Close()

	if idx2.Len() != origLen {
		t.Errorf("entries after reopen: got %d, want %d", idx2.Len(), origLen)
	}
	// Lookup for the last written offset must still resolve.
	if _, found := idx2.Lookup(4); !found {
		t.Error("Lookup(4) not found after reopen")
	}
}

func TestIndex_TruncatesPartialTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "0.index")

	idx, err := NewIndex(path, 0, 100)
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	if err := idx.MaybeAppend(0, 0, 10); err != nil {
		t.Fatalf("MaybeAppend: %v", err)
	}
	idx.Close()

	// Append 3 extra bytes to simulate a partial entry from a crash.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := f.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	// Reopen — the partial tail should be truncated silently.
	idx2, err := NewIndex(path, 0, 100)
	if err != nil {
		t.Fatalf("reopen after partial tail: %v", err)
	}
	defer idx2.Close()

	if idx2.Len() != 1 {
		t.Errorf("expected 1 entry after recovery, got %d", idx2.Len())
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size()%indexEntrySize != 0 {
		t.Errorf("index file size %d not a whole number of entries", info.Size())
	}
}

func TestIndex_LookupReturnsLargestLE(t *testing.T) {
	dir := t.TempDir()
	idx, err := NewIndex(filepath.Join(dir, "0.index"), 0, 1)
	if err != nil {
		t.Fatalf("NewIndex: %v", err)
	}
	defer idx.Close()

	// Force every append to be indexed by using interval=1.
	for i := uint32(0); i < 10; i++ {
		if err := idx.MaybeAppend(i*10, i*100, 10); err != nil {
			t.Fatalf("MaybeAppend(%d): %v", i, err)
		}
	}
	if idx.Len() != 10 {
		t.Fatalf("expected 10 entries, got %d", idx.Len())
	}

	// Target 25 should find entry for relOffset=20 (filePos=200).
	pos, found := idx.Lookup(25)
	if !found {
		t.Fatal("not found")
	}
	if pos != 200 {
		t.Errorf("Lookup(25)=%d, want 200", pos)
	}

	// Exact hit returns its own position.
	pos, _ = idx.Lookup(50)
	if pos != 500 {
		t.Errorf("Lookup(50)=%d, want 500", pos)
	}

	// Beyond last entry returns the last entry.
	pos, _ = idx.Lookup(999)
	if pos != 900 {
		t.Errorf("Lookup(999)=%d, want 900", pos)
	}
}
