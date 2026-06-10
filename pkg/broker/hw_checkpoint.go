package broker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"go.uber.org/zap"

	"github.com/prashanth8983/gofka/pkg/logger"
)

// hwCheckpointFilename is the broker-level file (one per broker, under
// logDir) persisting each partition's high-watermark as a JSON map of
// "topic-partition" -> hw, so committed visibility does not regress across
// restarts.
const hwCheckpointFilename = "replication-checkpoint.json"

// hwCheckpoint is the in-memory mirror of the high-watermark checkpoint
// file. Updates land in the map immediately; the file is rewritten
// atomically (temp + fsync + rename) by the ReplicaManager's flush loop only
// when something changed.
type hwCheckpoint struct {
	mu     sync.Mutex
	path   string
	values map[string]int64
	dirty  bool
}

// loadHWCheckpoint loads (or initializes) the checkpoint at path. A missing
// or corrupt file yields an empty checkpoint — the HW floor is rebuilt as
// partitions replicate.
func loadHWCheckpoint(path string) *hwCheckpoint {
	c := &hwCheckpoint{path: path, values: make(map[string]int64)}
	data, err := os.ReadFile(path)
	if err != nil {
		return c
	}
	var vals map[string]int64
	if err := json.Unmarshal(data, &vals); err != nil || vals == nil {
		return c
	}
	c.values = vals
	return c
}

// get returns the checkpointed HW for a partition key and whether one exists.
func (c *hwCheckpoint) get(key string) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	hw, ok := c.values[key]
	return hw, ok
}

// set records hw for a partition key if it is higher than the stored value
// (the HW is monotonic in-process) and marks the checkpoint dirty.
func (c *hwCheckpoint) set(key string, hw int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.values[key]; ok && cur >= hw {
		return
	}
	c.values[key] = hw
	c.dirty = true
}

// flush atomically persists the checkpoint if it changed since the last
// flush: write to a temp file, fsync, rename into place, fsync the directory.
func (c *hwCheckpoint) flush() error {
	c.mu.Lock()
	if !c.dirty {
		c.mu.Unlock()
		return nil
	}
	data, err := json.Marshal(c.values)
	if err != nil {
		c.mu.Unlock()
		return fmt.Errorf("failed to marshal HW checkpoint: %w", err)
	}
	c.dirty = false
	path := c.path
	c.mu.Unlock()

	if err := writeFileAtomic(path, data); err != nil {
		// Retry on the next flush tick.
		c.mu.Lock()
		c.dirty = true
		c.mu.Unlock()
		return err
	}
	return nil
}

// writeFileAtomic writes data to path via temp file + fsync + rename + dir
// fsync so a crash never leaves a torn checkpoint.
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to create temp file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("failed to write temp file: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("failed to sync temp file: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("failed to close temp file: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("failed to rename into place: %w", err)
	}
	// Best-effort directory fsync so the rename itself is durable.
	if d, err := os.Open(filepath.Dir(path)); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// flushHWCheckpoint persists the HW checkpoint if dirty; it runs on the
// ReplicaManager loop every 3s and once more on Stop.
func (rm *ReplicaManager) flushHWCheckpoint() {
	if err := rm.hwCheckpoint.flush(); err != nil {
		logger.Warn("Failed to write HW checkpoint", zap.Error(err))
	}
}

// restoredHW returns the checkpointed HW for a partition, capped at the
// current LEO of its local log (a truncated log must not report a HW past
// its end). The second return is false when no checkpoint entry exists.
func (rm *ReplicaManager) restoredHW(topic string, partition int32) (int64, bool) {
	hw, ok := rm.hwCheckpoint.get(partitionKey(topic, partition))
	if !ok {
		return 0, false
	}
	var leo int64
	if log := rm.broker.getLog(topic, partition); log != nil {
		leo = log.GetLogEndOffset()
	}
	if hw > leo {
		hw = leo
	}
	return hw, true
}
