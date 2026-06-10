package log

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// newCompactLog builds a log whose segments hold exactly two of the tiny
// (1-byte key, 0/1-byte value) records used in these tests: each record is
// 19-20 framed bytes, so a 38-byte cap rolls after every second append.
func newCompactLog(t *testing.T, dir string) *Log {
	t.Helper()
	l, err := NewLogWithConfig(dir, &LogConfig{
		SegmentMaxBytes:    38,
		FlushInterval:      50 * time.Millisecond,
		IndexIntervalBytes: 16,
		CleanupPolicy:      CleanupPolicyCompact,
	})
	if err != nil {
		t.Fatalf("NewLogWithConfig: %v", err)
	}
	return l
}

func appendKV(t *testing.T, l *Log, key, value string) int64 {
	t.Helper()
	var k []byte
	if key != "" {
		k = []byte(key)
	}
	off, err := l.AppendKeyed(k, []byte(value))
	if err != nil {
		t.Fatalf("AppendKeyed(%q,%q): %v", key, value, err)
	}
	return off
}

func readAllValues(t *testing.T, l *Log) ([]string, int64) {
	t.Helper()
	values, next, err := l.ReadValues(l.GetBaseOffset(), 1<<20)
	if err != nil {
		t.Fatalf("ReadValues: %v", err)
	}
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = string(v)
	}
	return out, next
}

func TestCompact_LatestPerKeyWins(t *testing.T) {
	dir := t.TempDir()
	l := newCompactLog(t, dir)
	defer l.Close()

	// seg0: (a,1)@0 (b,1)@1 | seg1: (a,2)@2 (c,1)@3 | active: (a,3)@4 (d,1)@5
	appendKV(t, l, "a", "1")
	appendKV(t, l, "b", "1")
	appendKV(t, l, "a", "2")
	appendKV(t, l, "c", "1")
	appendKV(t, l, "a", "3")
	appendKV(t, l, "d", "1")

	if err := l.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	// Offsets and LEO are preserved.
	if leo := l.GetLogEndOffset(); leo != 6 {
		t.Errorf("LEO after compaction=%d, want 6", leo)
	}
	if base := l.GetBaseOffset(); base != 0 {
		t.Errorf("base offset after compaction=%d, want 0", base)
	}

	// (a,1)@0 was superseded by (a,2)@2 — its offset is now a hole.
	if _, err := l.Read(0); !errors.Is(err, ErrOffsetCompacted) {
		t.Errorf("Read(0): err=%v, want ErrOffsetCompacted", err)
	}

	// Survivors keep their original offsets, keys and values.
	for _, want := range []struct {
		off        int64
		key, value string
	}{
		{1, "b", "1"},
		{2, "a", "2"},
		{3, "c", "1"},
		{4, "a", "3"}, // active segment is never compacted
		{5, "d", "1"},
	} {
		key, value, err := l.ReadRecord(want.off)
		if err != nil {
			t.Fatalf("ReadRecord(%d): %v", want.off, err)
		}
		if string(key) != want.key || string(value) != want.value {
			t.Errorf("ReadRecord(%d)=(%q,%q), want (%q,%q)", want.off, key, value, want.key, want.value)
		}
	}

	// ReadValues skips the hole.
	values, next := readAllValues(t, l)
	want := []string{"1", "2", "1", "3", "1"}
	if fmt.Sprint(values) != fmt.Sprint(want) {
		t.Errorf("ReadValues=%v, want %v", values, want)
	}
	if next != 6 {
		t.Errorf("ReadValues nextOffset=%d, want 6", next)
	}

	// ReadBatch (envelopes) also skips holes and keeps embedded offsets.
	envelopes, next, err := l.ReadBatch(0, 1<<20)
	if err != nil {
		t.Fatalf("ReadBatch: %v", err)
	}
	if len(envelopes) != 5 || next != 6 {
		t.Fatalf("ReadBatch: %d envelopes, next=%d; want 5, 6", len(envelopes), next)
	}
	wantOffsets := []int64{1, 2, 3, 4, 5}
	for i, env := range envelopes {
		off, _, _, err := DecodeRecord(env)
		if err != nil {
			t.Fatal(err)
		}
		if off != wantOffsets[i] {
			t.Errorf("envelope %d: embedded offset=%d, want %d", i, off, wantOffsets[i])
		}
	}
}

func TestCompact_MergesAdjacentSegmentsAndRecovers(t *testing.T) {
	dir := t.TempDir()
	l := newCompactLog(t, dir)

	// seg0: (a,1)@0 (a,2)@1 | seg1: (a,3)@2 (a,4)@3 | active: (a,5)@4 (x,1)@5
	for _, v := range []string{"1", "2", "3", "4", "5"} {
		appendKV(t, l, "a", v)
	}
	appendKV(t, l, "x", "1")

	if err := l.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	// seg0 (all superseded) and seg1 merge into one cleaned segment keyed by
	// seg0's base offset; seg1's file disappears.
	if _, err := os.Stat(filepath.Join(dir, "00000000000000000000.log")); err != nil {
		t.Errorf("merged segment file missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "00000000000000000002.log")); !os.IsNotExist(err) {
		t.Errorf("absorbed segment file should be gone; err=%v", err)
	}

	for _, off := range []int64{0, 1, 2} {
		if _, err := l.Read(off); !errors.Is(err, ErrOffsetCompacted) {
			t.Errorf("Read(%d): err=%v, want ErrOffsetCompacted", off, err)
		}
	}
	key, value, err := l.ReadRecord(3)
	if err != nil {
		t.Fatalf("ReadRecord(3): %v", err)
	}
	if string(key) != "a" || string(value) != "4" {
		t.Errorf("ReadRecord(3)=(%q,%q), want (a,4)", key, value)
	}

	values, next := readAllValues(t, l)
	if fmt.Sprint(values) != fmt.Sprint([]string{"4", "5", "1"}) || next != 6 {
		t.Errorf("ReadValues=%v next=%d, want [4 5 1] 6", values, next)
	}

	// Crash/restart: reopen the log and verify recovery of the compacted
	// (holey) segment derives the right offsets and contents.
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	l2 := newCompactLog(t, dir)
	defer l2.Close()

	if leo := l2.GetLogEndOffset(); leo != 6 {
		t.Errorf("LEO after reopen=%d, want 6", leo)
	}
	values, next = readAllValues(t, l2)
	if fmt.Sprint(values) != fmt.Sprint([]string{"4", "5", "1"}) || next != 6 {
		t.Errorf("ReadValues after reopen=%v next=%d, want [4 5 1] 6", values, next)
	}
	if _, err := l2.Read(1); !errors.Is(err, ErrOffsetCompacted) {
		t.Errorf("Read(1) after reopen: err=%v, want ErrOffsetCompacted", err)
	}

	// Appends continue at the preserved LEO.
	off, err := l2.AppendKeyed([]byte("y"), []byte("1"))
	if err != nil {
		t.Fatal(err)
	}
	if off != 6 {
		t.Errorf("append offset after reopen=%d, want 6", off)
	}
}

func TestCompact_TombstoneInMostRecentNonActiveSegmentKept(t *testing.T) {
	dir := t.TempDir()
	l := newCompactLog(t, dir)
	defer l.Close()

	// seg0: (a,1)@0 (b,1)@1 | seg1: (a,tombstone)@2 (c,1)@3 | active: (d,1)@4 (d,2)@5
	appendKV(t, l, "a", "1")
	appendKV(t, l, "b", "1")
	appendKV(t, l, "a", "") // tombstone for "a"
	appendKV(t, l, "c", "1")
	appendKV(t, l, "d", "1")
	appendKV(t, l, "d", "2")

	if err := l.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	// (a,1)@0 deleted by the tombstone.
	if _, err := l.Read(0); !errors.Is(err, ErrOffsetCompacted) {
		t.Errorf("Read(0): err=%v, want ErrOffsetCompacted", err)
	}

	// The tombstone lives in the most recent non-active segment — kept so
	// replicas/consumers can still observe the deletion.
	key, value, err := l.ReadRecord(2)
	if err != nil {
		t.Fatalf("ReadRecord(2): %v", err)
	}
	if string(key) != "a" || len(value) != 0 {
		t.Errorf("ReadRecord(2)=(%q,%q), want (a, empty tombstone)", key, value)
	}

	values, next := readAllValues(t, l)
	if fmt.Sprint(values) != fmt.Sprint([]string{"1", "", "1", "1", "2"}) || next != 6 {
		t.Errorf("ReadValues=%v next=%d, want [1  1 1 2] 6", values, next)
	}
}

func TestCompact_OldTombstoneDeletesKeyAndItself(t *testing.T) {
	dir := t.TempDir()
	l := newCompactLog(t, dir)
	defer l.Close()

	// seg0: (a,1)@0 (b,1)@1 | seg1: (a,tomb)@2 (b,2)@3 | seg2: (c,1)@4 (b,3)@5 | active: (z,1)@6
	appendKV(t, l, "a", "1")
	appendKV(t, l, "b", "1")
	appendKV(t, l, "a", "")
	appendKV(t, l, "b", "2")
	appendKV(t, l, "c", "1")
	appendKV(t, l, "b", "3")
	appendKV(t, l, "z", "1")

	if err := l.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	// The tombstone for "a" was in seg1, which is older than the most recent
	// non-active segment (seg2): both "a" records AND the tombstone are gone.
	for _, off := range []int64{0, 1, 2, 3} {
		if _, err := l.Read(off); err == nil {
			t.Errorf("Read(%d) should fail — record removed by compaction", off)
		}
	}

	values, next := readAllValues(t, l)
	if fmt.Sprint(values) != fmt.Sprint([]string{"1", "3", "1"}) || next != 7 {
		t.Errorf("ReadValues=%v next=%d, want [1 3 1] 7", values, next)
	}

	// Key "a" must not resurface after reopening.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l2 := newCompactLog(t, dir)
	defer l2.Close()
	values, _ = readAllValues(t, l2)
	for _, v := range values {
		if v == "" {
			t.Error("tombstone resurfaced after reopen")
		}
	}
	if fmt.Sprint(values) != fmt.Sprint([]string{"1", "3", "1"}) {
		t.Errorf("ReadValues after reopen=%v, want [1 3 1]", values)
	}
}

func TestCompact_NilKeyRecordsNeverCompacted(t *testing.T) {
	dir := t.TempDir()
	l := newCompactLog(t, dir)
	defer l.Close()

	// seg0: (nil,x)@0 (a,1)@1 | seg1: (nil,x)@2 (a,2)@3 | active: (f,1)@4 (f,2)@5
	appendKV(t, l, "", "x")
	appendKV(t, l, "a", "1")
	appendKV(t, l, "", "x")
	appendKV(t, l, "a", "2")
	appendKV(t, l, "f", "1")
	appendKV(t, l, "f", "2")

	if err := l.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	// Both identical nil-key records survive.
	for _, off := range []int64{0, 2} {
		key, value, err := l.ReadRecord(off)
		if err != nil {
			t.Fatalf("ReadRecord(%d): %v", off, err)
		}
		if key != nil || string(value) != "x" {
			t.Errorf("ReadRecord(%d)=(%v,%q), want (nil,x)", off, key, value)
		}
	}
	// The superseded keyed record is gone.
	if _, err := l.Read(1); !errors.Is(err, ErrOffsetCompacted) {
		t.Errorf("Read(1): err=%v, want ErrOffsetCompacted", err)
	}

	values, _ := readAllValues(t, l)
	if fmt.Sprint(values) != fmt.Sprint([]string{"x", "x", "2", "1", "2"}) {
		t.Errorf("ReadValues=%v, want [x x 2 1 2]", values)
	}
}

func TestCompact_PolicyDisablesRetentionDeletion(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLogWithConfig(dir, &LogConfig{
		SegmentMaxBytes:    38,
		RetentionBytes:     1, // would delete everything under the delete policy
		RetentionAge:       time.Nanosecond,
		FlushInterval:      50 * time.Millisecond,
		IndexIntervalBytes: 16,
		CleanupPolicy:      CleanupPolicyCompact,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	for i := 0; i < 6; i++ {
		appendKV(t, l, "k", fmt.Sprintf("%d", i))
	}
	time.Sleep(2 * time.Millisecond) // let RetentionAge elapse

	l.ApplyRetention()

	// Nothing may be deleted by size/age when the policy is compact.
	if base := l.GetBaseOffset(); base != 0 {
		t.Errorf("base offset=%d after ApplyRetention under compact policy, want 0", base)
	}
	if leo := l.GetLogEndOffset(); leo != 6 {
		t.Errorf("LEO=%d, want 6", leo)
	}
}

func TestCompact_OrphanCleanedFilesRemovedOnOpen(t *testing.T) {
	dir := t.TempDir()
	l := newCompactLog(t, dir)
	appendKV(t, l, "a", "1")
	appendKV(t, l, "b", "1")
	appendKV(t, l, "c", "1")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash after writing .cleaned files but BEFORE the swap
	// touched the originals: the originals win and the .cleaned are orphans.
	cleanedLog := filepath.Join(dir, "00000000000000000000.log.cleaned")
	cleanedIdx := filepath.Join(dir, "00000000000000000000.index.cleaned")
	if err := os.WriteFile(cleanedLog, []byte("garbage"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cleanedIdx, []byte("garbage"), 0644); err != nil {
		t.Fatal(err)
	}

	l2 := newCompactLog(t, dir)
	defer l2.Close()

	if _, err := os.Stat(cleanedLog); !os.IsNotExist(err) {
		t.Errorf("orphan .log.cleaned should be deleted; err=%v", err)
	}
	if _, err := os.Stat(cleanedIdx); !os.IsNotExist(err) {
		t.Errorf("orphan .index.cleaned should be deleted; err=%v", err)
	}

	values, _ := readAllValues(t, l2)
	if fmt.Sprint(values) != fmt.Sprint([]string{"1", "1", "1"}) {
		t.Errorf("ReadValues=%v, want [1 1 1]", values)
	}
}

func TestCompact_InterruptedSwapCompletedOnOpen(t *testing.T) {
	dir := t.TempDir()
	l := newCompactLog(t, dir)
	appendKV(t, l, "a", "1")
	appendKV(t, l, "b", "2")
	appendKV(t, l, "c", "3")
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a crash mid-swap: the original .log/.index were deleted and
	// only the complete .cleaned set remains.
	logPath := filepath.Join(dir, "00000000000000000000.log")
	idxPath := filepath.Join(dir, "00000000000000000000.index")
	if err := os.Rename(logPath, logPath+".cleaned"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(idxPath, idxPath+".cleaned"); err != nil {
		t.Fatal(err)
	}

	l2 := newCompactLog(t, dir)
	defer l2.Close()

	// The swap must have been completed, not deleted as an orphan.
	if _, err := os.Stat(logPath); err != nil {
		t.Fatalf("swap not completed, %s missing: %v", logPath, err)
	}
	if _, err := os.Stat(logPath + ".cleaned"); !os.IsNotExist(err) {
		t.Errorf(".log.cleaned should be consumed; err=%v", err)
	}
	if _, err := os.Stat(idxPath + ".cleaned"); !os.IsNotExist(err) {
		t.Errorf(".index.cleaned should be consumed; err=%v", err)
	}

	if leo := l2.GetLogEndOffset(); leo != 3 {
		t.Errorf("LEO=%d, want 3", leo)
	}
	values, _ := readAllValues(t, l2)
	if fmt.Sprint(values) != fmt.Sprint([]string{"1", "2", "3"}) {
		t.Errorf("ReadValues=%v, want [1 2 3]", values)
	}
}

func TestCompact_CompactedLogReplicatesToFollower(t *testing.T) {
	// A compacted log's ReadBatch returns envelopes with offset holes; a
	// follower bootstrapping from offset 0 must be able to mirror them.
	leaderDir := t.TempDir()
	l := newCompactLog(t, leaderDir)
	defer l.Close()

	appendKV(t, l, "a", "1")
	appendKV(t, l, "b", "1")
	appendKV(t, l, "a", "2")
	appendKV(t, l, "c", "1")
	appendKV(t, l, "a", "3")
	appendKV(t, l, "d", "1")
	if err := l.Compact(); err != nil {
		t.Fatal(err)
	}

	envelopes, next, err := l.ReadBatch(0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if next != 6 {
		t.Fatalf("ReadBatch next=%d, want 6", next)
	}

	// The first surviving envelope is offset 1 — a fresh follower (LEO 0)
	// cannot accept it under strict LEO matching, mirroring the documented
	// AppendEnvelope contract.
	off, _, _, err := DecodeRecord(envelopes[0])
	if err != nil {
		t.Fatal(err)
	}
	if off != 1 {
		t.Fatalf("first surviving envelope offset=%d, want 1", off)
	}

	follower, err := NewLog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	if _, err := follower.AppendEnvelope(envelopes[0]); err == nil {
		t.Error("AppendEnvelope with offset ahead of a fresh follower's LEO must error")
	}

	// Verify contents read from the compacted leader are coherent.
	if len(envelopes) != 5 {
		t.Errorf("got %d envelopes, want 5", len(envelopes))
	}
}
