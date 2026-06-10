package log

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// tieredTestValue builds a deterministic, padded record value so a small
// SegmentMaxBytes forces several rolls.
func tieredTestValue(i int) []byte {
	return []byte(fmt.Sprintf("value-%04d-%s", i, strings.Repeat("x", 40)))
}

// newTieredTestLog creates a Log in <root>/topicA/partition-0 backed by a
// FilesystemRemoteStorage in <root>/remote, with tiny segments and a local
// retention that evicts every uploaded closed segment.
func newTieredTestLog(t *testing.T, root string, mutate func(*LogConfig)) (*Log, *FilesystemRemoteStorage, string) {
	t.Helper()

	remote, err := NewFilesystemRemoteStorage(filepath.Join(root, "remote"))
	if err != nil {
		t.Fatalf("failed to create remote storage: %v", err)
	}

	logDir := filepath.Join(root, "topicA", "partition-0")
	config := DefaultLogConfig()
	config.SegmentMaxBytes = 200 // ~3 records of ~67 bytes per segment
	config.RemoteStorage = remote
	config.LocalRetentionBytes = 1 // evict every uploaded closed segment
	config.RetentionBytes = 0
	config.RetentionAge = 0
	if mutate != nil {
		mutate(config)
	}

	l, err := NewLogWithConfig(logDir, config)
	if err != nil {
		t.Fatalf("failed to create log: %v", err)
	}
	return l, remote, logDir
}

// appendN appends n padded records and returns the log end offset.
func tieredAppendN(t *testing.T, l *Log, n int) int64 {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := l.Append(tieredTestValue(i)); err != nil {
			t.Fatalf("failed to append record %d: %v", i, err)
		}
	}
	return l.GetLogEndOffset()
}

// localLogFiles counts the .log files directly in dir (the fetch cache is a
// subdirectory and is not counted).
func localLogFiles(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("failed to read log dir: %v", err)
	}
	n := 0
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".log") {
			n++
		}
	}
	return n
}

// readAllValues drains ReadValues from startOffset to the LEO.
func tieredReadAll(t *testing.T, l *Log, startOffset int64) [][]byte {
	t.Helper()
	var values [][]byte
	offset := startOffset
	leo := l.GetLogEndOffset()
	for offset < leo {
		batch, next, err := l.ReadValues(offset, 1024)
		if err != nil {
			t.Fatalf("ReadValues(%d) failed: %v", offset, err)
		}
		if next <= offset {
			t.Fatalf("ReadValues(%d) made no progress (next=%d)", offset, next)
		}
		values = append(values, batch...)
		offset = next
	}
	return values
}

func TestTieredUploadAndLocalEviction(t *testing.T) {
	root := t.TempDir()
	l, remote, logDir := newTieredTestLog(t, root, nil)
	defer l.Close()

	const numRecords = 20
	tieredAppendN(t, l, numRecords)
	before := localLogFiles(t, logDir)
	if before < 3 {
		t.Fatalf("expected several local segments before tiering, got %d", before)
	}

	l.TierAndApplyRetention()

	// (a) closed segments are uploaded...
	infos, err := remote.ListSegments(partitionDirFor(logDir))
	if err != nil {
		t.Fatalf("ListSegments failed: %v", err)
	}
	if len(infos) == 0 {
		t.Fatal("expected uploaded remote segments, got none")
	}
	if infos[0].BaseOffset != 0 {
		t.Errorf("expected earliest remote base offset 0, got %d", infos[0].BaseOffset)
	}
	for i := 1; i < len(infos); i++ {
		if infos[i].BaseOffset != infos[i-1].NextOffset {
			t.Errorf("remote segments not contiguous: %d -> %d", infos[i-1].NextOffset, infos[i].BaseOffset)
		}
	}

	// ...and locally deleted (only the active segment remains).
	after := localLogFiles(t, logDir)
	if after != 1 {
		t.Errorf("expected only the active segment locally after tiering, got %d files", after)
	}

	l.mu.RLock()
	localBase := l.segments[0].BaseOffset()
	l.mu.RUnlock()
	if localBase == 0 {
		t.Error("expected local base offset to advance past 0 after local eviction")
	}

	// (c) GetBaseOffset reflects remote availability.
	if base := l.GetBaseOffset(); base != 0 {
		t.Errorf("expected GetBaseOffset 0 (earliest remote), got %d", base)
	}
}

func TestTieredReadAcrossBoundary(t *testing.T) {
	root := t.TempDir()
	l, _, _ := newTieredTestLog(t, root, nil)
	defer l.Close()

	const numRecords = 20
	leo := tieredAppendN(t, l, numRecords)
	l.TierAndApplyRetention()

	// (b) ReadValues from 0 spans remote + local and returns every record.
	values := tieredReadAll(t, l, 0)
	if int64(len(values)) != leo {
		t.Fatalf("expected %d values across remote+local, got %d", leo, len(values))
	}
	for i, v := range values {
		if string(v) != string(tieredTestValue(i)) {
			t.Errorf("record %d mismatch: got %q", i, v)
		}
	}

	// Single-offset reads below the local base offset hit the remote tier.
	for _, off := range []int64{0, 1, 5} {
		v, err := l.Read(off)
		if err != nil {
			t.Fatalf("Read(%d) from remote tier failed: %v", off, err)
		}
		if string(v) != string(tieredTestValue(int(off))) {
			t.Errorf("Read(%d) mismatch: got %q", off, v)
		}
	}
}

func TestTieredTotalRetentionDeletesRemote(t *testing.T) {
	root := t.TempDir()
	l, remote, logDir := newTieredTestLog(t, root, func(c *LogConfig) {
		// Total footprint cap small enough that old remote segments expire.
		c.RetentionBytes = 400
		c.LocalRetentionBytes = 1
	})
	defer l.Close()

	tieredAppendN(t, l, 30)
	l.TierAndApplyRetention()
	// Second pass: uploads from the first pass are now subject to total
	// retention accounting.
	l.TierAndApplyRetention()

	infos, err := remote.ListSegments(partitionDirFor(logDir))
	if err != nil {
		t.Fatalf("ListSegments failed: %v", err)
	}
	for _, info := range infos {
		if info.BaseOffset == 0 {
			t.Fatal("expected total retention to delete the oldest remote segment")
		}
	}

	base := l.GetBaseOffset()
	if base == 0 {
		t.Error("expected GetBaseOffset to advance after total retention deleted remote segments")
	}

	// The new base offset must still be readable.
	values := tieredReadAll(t, l, base)
	if len(values) == 0 {
		t.Fatal("expected readable records from the new base offset")
	}
	if string(values[0]) != string(tieredTestValue(int(base))) {
		t.Errorf("record %d mismatch after retention: got %q", base, values[0])
	}
}

func TestTieredReopenReseedsRemote(t *testing.T) {
	root := t.TempDir()
	l, remote, logDir := newTieredTestLog(t, root, nil)

	const numRecords = 20
	leo := tieredAppendN(t, l, numRecords)
	l.TierAndApplyRetention()
	if err := l.Close(); err != nil {
		t.Fatalf("failed to close log: %v", err)
	}

	// (d) reopen on the same dirs + remote: the remote list is reseeded and
	// old offsets are still readable.
	config := DefaultLogConfig()
	config.SegmentMaxBytes = 200
	config.RemoteStorage = remote
	config.LocalRetentionBytes = 1
	reopened, err := NewLogWithConfig(logDir, config)
	if err != nil {
		t.Fatalf("failed to reopen log: %v", err)
	}
	defer reopened.Close()

	if base := reopened.GetBaseOffset(); base != 0 {
		t.Errorf("expected GetBaseOffset 0 after reopen, got %d", base)
	}
	if got := reopened.GetLogEndOffset(); got != leo {
		t.Errorf("expected LEO %d after reopen, got %d", leo, got)
	}

	values := tieredReadAll(t, reopened, 0)
	if int64(len(values)) != leo {
		t.Fatalf("expected %d values after reopen, got %d", leo, len(values))
	}
	for i, v := range values {
		if string(v) != string(tieredTestValue(i)) {
			t.Errorf("record %d mismatch after reopen: got %q", i, v)
		}
	}

	// Closed segments already in the remote tier are not re-uploaded, and a
	// tiering pass on the reopened log keeps everything readable.
	reopened.TierAndApplyRetention()
	if base := reopened.GetBaseOffset(); base != 0 {
		t.Errorf("expected GetBaseOffset 0 after reopened tiering pass, got %d", base)
	}
}

func TestTieredLRUEviction(t *testing.T) {
	root := t.TempDir()
	l, remote, logDir := newTieredTestLog(t, root, nil)
	defer l.Close()

	// Enough records for well over maxOpenRemoteSegments remote segments.
	const numRecords = 40
	tieredAppendN(t, l, numRecords)
	l.TierAndApplyRetention()

	infos, err := remote.ListSegments(partitionDirFor(logDir))
	if err != nil {
		t.Fatalf("ListSegments failed: %v", err)
	}
	if len(infos) <= maxOpenRemoteSegments {
		t.Fatalf("test needs more than %d remote segments, got %d", maxOpenRemoteSegments, len(infos))
	}

	// (e) touch every remote segment twice (forward then backward) so the
	// LRU cap is exercised and evicted segments are re-fetched.
	touch := func(info RemoteSegmentInfo) {
		v, err := l.Read(info.BaseOffset)
		if err != nil {
			t.Fatalf("Read(%d) failed: %v", info.BaseOffset, err)
		}
		if string(v) != string(tieredTestValue(int(info.BaseOffset))) {
			t.Errorf("Read(%d) mismatch: got %q", info.BaseOffset, v)
		}
	}
	for _, info := range infos {
		touch(info)
	}
	for i := len(infos) - 1; i >= 0; i-- {
		touch(infos[i])
	}

	l.mu.RLock()
	open := len(l.remote.open)
	lru := len(l.remote.lru)
	l.mu.RUnlock()
	if open > maxOpenRemoteSegments {
		t.Errorf("expected at most %d open remote segments, got %d", maxOpenRemoteSegments, open)
	}
	if lru != open {
		t.Errorf("LRU list (%d) and open map (%d) out of sync", lru, open)
	}

	// Cached files of evicted segments are deleted: at most cap remain.
	cacheDir := filepath.Join(logDir, ".remote-cache")
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("failed to read cache dir: %v", err)
	}
	cachedLogs := 0
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			cachedLogs++
		}
	}
	if cachedLogs > maxOpenRemoteSegments {
		t.Errorf("expected at most %d cached .log files, got %d", maxOpenRemoteSegments, cachedLogs)
	}

	// A full scan still returns every record after evictions.
	values := tieredReadAll(t, l, 0)
	if len(values) != numRecords {
		t.Errorf("expected %d values after LRU churn, got %d", numRecords, len(values))
	}
}

func TestTieredCompactPolicyDisablesTiering(t *testing.T) {
	root := t.TempDir()
	l, remote, logDir := newTieredTestLog(t, root, func(c *LogConfig) {
		c.CleanupPolicy = CleanupPolicyCompact
		c.RetentionAge = time.Nanosecond // would delete everything if applied
	})
	defer l.Close()

	for i := 0; i < 20; i++ {
		if _, err := l.AppendKeyed([]byte(fmt.Sprintf("key-%d", i%3)), tieredTestValue(i)); err != nil {
			t.Fatalf("failed to append record %d: %v", i, err)
		}
	}

	// (f) compact policy: TierAndApplyRetention must neither upload nor
	// delete anything.
	before := localLogFiles(t, logDir)
	l.TierAndApplyRetention()

	infos, err := remote.ListSegments(partitionDirFor(logDir))
	if err != nil {
		t.Fatalf("ListSegments failed: %v", err)
	}
	if len(infos) != 0 {
		t.Errorf("expected no remote segments for compacted topic, got %d", len(infos))
	}
	if after := localLogFiles(t, logDir); after != before {
		t.Errorf("expected local segments untouched (%d), got %d", before, after)
	}
	if base := l.GetBaseOffset(); base != 0 {
		t.Errorf("expected base offset 0, got %d", base)
	}
}
