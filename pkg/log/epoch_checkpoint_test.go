package log

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func appendN(t *testing.T, l *Log, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := l.Append([]byte(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
}

func TestEpochCheckpoint_EndOffsetSemantics(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir)
	if err != nil {
		t.Fatalf("NewLog: %v", err)
	}
	defer l.Close()

	// No epochs recorded yet.
	if _, _, ok := l.EndOffsetForEpoch(5); ok {
		t.Error("EndOffsetForEpoch on empty checkpoint should report ok=false")
	}

	if err := l.RecordEpochStart(1, 0); err != nil {
		t.Fatalf("RecordEpochStart: %v", err)
	}
	appendN(t, l, 5) // LEO = 5

	// Last recorded epoch: end offset is the current LEO.
	epoch, end, ok := l.EndOffsetForEpoch(1)
	if !ok || epoch != 1 || end != 5 {
		t.Errorf("EndOffsetForEpoch(1)=(%d,%d,%v), want (1,5,true)", epoch, end, ok)
	}

	// Requested epoch above the last recorded: largest <= requested wins.
	epoch, end, ok = l.EndOffsetForEpoch(2)
	if !ok || epoch != 1 || end != 5 {
		t.Errorf("EndOffsetForEpoch(2)=(%d,%d,%v), want (1,5,true)", epoch, end, ok)
	}

	// Requested epoch below every recorded epoch.
	if _, _, ok := l.EndOffsetForEpoch(0); ok {
		t.Error("EndOffsetForEpoch(0) should report ok=false")
	}

	if err := l.RecordEpochStart(3, 5); err != nil {
		t.Fatalf("RecordEpochStart(3): %v", err)
	}
	appendN(t, l, 3) // LEO = 8

	// Non-last epoch: end offset is the next epoch's start offset.
	epoch, end, ok = l.EndOffsetForEpoch(1)
	if !ok || epoch != 1 || end != 5 {
		t.Errorf("EndOffsetForEpoch(1)=(%d,%d,%v), want (1,5,true)", epoch, end, ok)
	}
	epoch, end, ok = l.EndOffsetForEpoch(2) // gap epoch — falls back to 1
	if !ok || epoch != 1 || end != 5 {
		t.Errorf("EndOffsetForEpoch(2)=(%d,%d,%v), want (1,5,true)", epoch, end, ok)
	}
	epoch, end, ok = l.EndOffsetForEpoch(3)
	if !ok || epoch != 3 || end != 8 {
		t.Errorf("EndOffsetForEpoch(3)=(%d,%d,%v), want (3,8,true)", epoch, end, ok)
	}
	epoch, end, ok = l.EndOffsetForEpoch(7)
	if !ok || epoch != 3 || end != 8 {
		t.Errorf("EndOffsetForEpoch(7)=(%d,%d,%v), want (3,8,true)", epoch, end, ok)
	}

	// Regressions and duplicates are ignored (monotonic).
	if err := l.RecordEpochStart(2, 7); err != nil {
		t.Fatalf("RecordEpochStart regression: %v", err)
	}
	if err := l.RecordEpochStart(3, 99); err != nil {
		t.Fatalf("RecordEpochStart duplicate: %v", err)
	}
	epoch, end, ok = l.EndOffsetForEpoch(2)
	if !ok || epoch != 1 || end != 5 {
		t.Errorf("after ignored regression: EndOffsetForEpoch(2)=(%d,%d,%v), want (1,5,true)", epoch, end, ok)
	}
	epoch, end, ok = l.EndOffsetForEpoch(3)
	if !ok || epoch != 3 || end != 8 {
		t.Errorf("after ignored duplicate: EndOffsetForEpoch(3)=(%d,%d,%v), want (3,8,true)", epoch, end, ok)
	}
}

func TestEpochCheckpoint_PersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir)
	if err != nil {
		t.Fatalf("NewLog: %v", err)
	}

	if err := l.RecordEpochStart(1, 0); err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 4)
	if err := l.RecordEpochStart(2, 4); err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 2) // LEO 6
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// The checkpoint file is persisted in the log dir.
	if _, err := os.Stat(filepath.Join(dir, epochCheckpointFilename)); err != nil {
		t.Fatalf("checkpoint file missing: %v", err)
	}

	l2, err := NewLog(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer l2.Close()

	entries := l2.EpochEntries()
	want := []EpochEntry{{Epoch: 1, StartOffset: 0}, {Epoch: 2, StartOffset: 4}}
	if len(entries) != len(want) {
		t.Fatalf("entries=%v, want %v", entries, want)
	}
	for i := range want {
		if entries[i] != want[i] {
			t.Errorf("entry %d=%v, want %v", i, entries[i], want[i])
		}
	}

	epoch, end, ok := l2.EndOffsetForEpoch(1)
	if !ok || epoch != 1 || end != 4 {
		t.Errorf("EndOffsetForEpoch(1)=(%d,%d,%v), want (1,4,true)", epoch, end, ok)
	}
	epoch, end, ok = l2.EndOffsetForEpoch(2)
	if !ok || epoch != 2 || end != 6 {
		t.Errorf("EndOffsetForEpoch(2)=(%d,%d,%v), want (2,6,true)", epoch, end, ok)
	}
}

func TestEpochCheckpoint_TruncatedWithLog(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir)
	if err != nil {
		t.Fatalf("NewLog: %v", err)
	}
	defer l.Close()

	if err := l.RecordEpochStart(1, 0); err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 5)
	if err := l.RecordEpochStart(2, 5); err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 3)
	if err := l.RecordEpochStart(3, 8); err != nil {
		t.Fatal(err)
	}
	appendN(t, l, 2) // LEO 10

	// Log truncation drops epoch entries whose start offset is >= the
	// truncation point.
	if err := l.TruncateTo(6); err != nil {
		t.Fatalf("TruncateTo: %v", err)
	}
	entries := l.EpochEntries()
	if len(entries) != 2 || entries[1].Epoch != 2 {
		t.Fatalf("entries after TruncateTo(6)=%v, want epochs [1 2]", entries)
	}

	// Epoch 3 is gone; the answer falls back to epoch 2 ending at the new LEO.
	epoch, end, ok := l.EndOffsetForEpoch(3)
	if !ok || epoch != 2 || end != 6 {
		t.Errorf("EndOffsetForEpoch(3)=(%d,%d,%v), want (2,6,true)", epoch, end, ok)
	}

	// Direct epoch truncation.
	l.TruncateEpochsFrom(5)
	entries = l.EpochEntries()
	if len(entries) != 1 || entries[0].Epoch != 1 {
		t.Fatalf("entries after TruncateEpochsFrom(5)=%v, want epoch [1]", entries)
	}
	epoch, end, ok = l.EndOffsetForEpoch(2)
	if !ok || epoch != 1 || end != 6 {
		t.Errorf("EndOffsetForEpoch(2)=(%d,%d,%v), want (1,6,true)", epoch, end, ok)
	}
}
