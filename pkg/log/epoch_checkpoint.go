package log

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// epochCheckpointFilename is the per-log checkpoint file holding the
// leader-epoch -> start-offset history (KIP-101 style).
const epochCheckpointFilename = "leader-epoch-checkpoint"

// EpochEntry is one entry of the leader-epoch checkpoint: the first offset
// written under the given leader epoch.
type EpochEntry struct {
	Epoch       int32 `json:"epoch"`
	StartOffset int64 `json:"startOffset"`
}

// epochCheckpoint is the in-memory mirror of the leader-epoch checkpoint
// file. Entries are kept sorted by epoch (which implies sorted by start
// offset, since both are monotonic). Every mutation is persisted with an
// atomic temp-file + rename write.
type epochCheckpoint struct {
	mu      sync.Mutex
	path    string
	entries []EpochEntry
}

// openEpochCheckpoint loads (or initializes) the checkpoint at path. A
// missing file yields an empty checkpoint; an unreadable/corrupt file is
// treated as empty rather than failing the log open, since the checkpoint is
// reconstructed as leadership changes.
func openEpochCheckpoint(path string) (*epochCheckpoint, error) {
	c := &epochCheckpoint{path: path}

	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return c, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read epoch checkpoint: %w", err)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return c, nil
	}
	if err := json.Unmarshal(data, &c.entries); err != nil {
		// Corrupt checkpoint (e.g. torn write without the atomic rename) —
		// start empty; epoch history will be re-recorded by the leader.
		c.entries = nil
		return c, nil
	}
	sort.Slice(c.entries, func(a, b int) bool { return c.entries[a].Epoch < c.entries[b].Epoch })
	return c, nil
}

// persistLocked atomically rewrites the checkpoint file (temp file + fsync +
// rename + dir fsync). Caller must hold c.mu.
func (c *epochCheckpoint) persistLocked() error {
	data, err := json.Marshal(c.entries)
	if err != nil {
		return fmt.Errorf("failed to marshal epoch checkpoint: %w", err)
	}

	tmp := c.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to create epoch checkpoint temp file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("failed to write epoch checkpoint: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("failed to sync epoch checkpoint: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("failed to close epoch checkpoint: %w", err)
	}
	if err := os.Rename(tmp, c.path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("failed to rename epoch checkpoint into place: %w", err)
	}
	syncDir(filepath.Dir(c.path))
	return nil
}

// recordEpochStart appends an entry if epoch is strictly greater than the
// last recorded epoch. Duplicates and regressions are ignored (monotonic).
func (c *epochCheckpoint) recordEpochStart(epoch int32, startOffset int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.entries) > 0 && epoch <= c.entries[len(c.entries)-1].Epoch {
		return nil
	}
	c.entries = append(c.entries, EpochEntry{Epoch: epoch, StartOffset: startOffset})
	return c.persistLocked()
}

// endOffsetForEpoch returns the largest recorded epoch <= the requested
// epoch, with endOffset = the start offset of the NEXT recorded epoch, or
// logEndOffset if it is the last recorded epoch. ok is false if no epochs
// are recorded, or every recorded epoch is greater than the requested one.
func (c *epochCheckpoint) endOffsetForEpoch(epoch int32, logEndOffset int64) (foundEpoch int32, endOffset int64, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.entries) == 0 {
		return 0, 0, false
	}

	// First entry with Epoch > epoch; the one before it is the answer.
	idx := sort.Search(len(c.entries), func(i int) bool { return c.entries[i].Epoch > epoch })
	if idx == 0 {
		return 0, 0, false
	}

	entry := c.entries[idx-1]
	if idx < len(c.entries) {
		return entry.Epoch, c.entries[idx].StartOffset, true
	}
	return entry.Epoch, logEndOffset, true
}

// TruncateFrom drops all entries whose start offset is >= offset. Used when
// the log is truncated so the epoch history never refers to removed records.
func (c *epochCheckpoint) TruncateFrom(offset int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	keep := c.entries[:0]
	for _, e := range c.entries {
		if e.StartOffset < offset {
			keep = append(keep, e)
		}
	}
	if len(keep) == len(c.entries) {
		return nil
	}
	c.entries = keep
	return c.persistLocked()
}

// epochEntries returns a copy of the recorded entries (for tests/inspection).
func (c *epochCheckpoint) epochEntries() []EpochEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]EpochEntry, len(c.entries))
	copy(out, c.entries)
	return out
}

// RecordEpochStart records that the given leader epoch starts at startOffset.
// Entries are monotonic by epoch: an epoch <= the last recorded one is
// ignored. The checkpoint is persisted atomically on change.
func (l *Log) RecordEpochStart(epoch int32, startOffset int64) error {
	return l.epochs.recordEpochStart(epoch, startOffset)
}

// EndOffsetForEpoch returns the largest recorded epoch <= the requested
// epoch and the end offset of that epoch: the start offset of the next
// recorded epoch, or the current log end offset if it is the latest epoch.
// ok is false if no usable epoch is recorded.
func (l *Log) EndOffsetForEpoch(epoch int32) (foundEpoch int32, endOffset int64, ok bool) {
	leo := l.GetLogEndOffset()
	return l.epochs.endOffsetForEpoch(epoch, leo)
}

// TruncateEpochsFrom drops checkpoint entries whose start offset is >=
// offset. Log.TruncateTo calls this automatically.
func (l *Log) TruncateEpochsFrom(offset int64) {
	_ = l.epochs.TruncateFrom(offset)
}

// EpochEntries returns a snapshot of the recorded leader-epoch history.
func (l *Log) EpochEntries() []EpochEntry {
	return l.epochs.epochEntries()
}

// syncDir fsyncs a directory so renames/removals inside it are durable.
// Best-effort: errors are ignored (some platforms do not support it).
func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}
