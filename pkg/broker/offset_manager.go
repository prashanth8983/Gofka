package broker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/zap"

	logpkg "github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/logger"
	metadatapkg "github.com/prashanth8983/gofka/pkg/metadata"
)

// OffsetManager manages consumer offsets for topics and partitions
type OffsetManager struct {
	mu        sync.RWMutex
	broker    *Broker
	offsetDir string

	// In-memory offset cache
	offsets map[string]map[string]map[int32]*OffsetMetadata // groupID -> topic -> partition -> offset metadata

	// loadedPartitions tracks which partitions of the replicated offsets
	// topic have been replayed into the in-memory cache. A coordinator
	// replays an offsets partition lazily the first time it serves a group
	// hashing to it (e.g. after a restart or a leadership failover).
	loadedPartitions map[int32]bool

	// Leader epoch tracking
	leaderEpochs map[string]map[int32]int32 // topic -> partition -> leader epoch

	// Offset retention
	retentionTime   time.Duration
	compactInterval time.Duration
	lastCompaction  time.Time

	// Configuration
	commitInterval time.Duration
	autoCommit     bool

	done     chan struct{}
	stopOnce sync.Once
}

// OffsetMetadata stores detailed offset information
type OffsetMetadata struct {
	Offset        int64     `json:"offset"`
	LeaderEpoch   int32     `json:"leader_epoch"`
	Timestamp     time.Time `json:"timestamp"`
	Metadata      string    `json:"metadata,omitempty"`
	CommitTime    time.Time `json:"commit_time"`
}

// OffsetCommit represents an offset commit request
type OffsetCommit struct {
	GroupID     string    `json:"group_id"`
	Topic       string    `json:"topic"`
	Partition   int32     `json:"partition"`
	Offset      int64     `json:"offset"`
	Timestamp   time.Time `json:"timestamp"`
	Metadata    string    `json:"metadata"`
	LeaderEpoch int32     `json:"leader_epoch"`
}

// OffsetFetch represents an offset fetch request
type OffsetFetch struct {
	GroupID   string `json:"group_id"`
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
}

// NewOffsetManager creates a new OffsetManager
func NewOffsetManager(broker *Broker, offsetDir string) *OffsetManager {
	return &OffsetManager{
		broker:           broker,
		offsetDir:        offsetDir,
		offsets:          make(map[string]map[string]map[int32]*OffsetMetadata),
		loadedPartitions: make(map[int32]bool),
		leaderEpochs:    make(map[string]map[int32]int32),
		commitInterval:  5 * time.Second,
		autoCommit:      true,
		retentionTime:   7 * 24 * time.Hour, // 7 days default retention
		compactInterval: 1 * time.Hour,      // Compact every hour
		lastCompaction:  time.Now(),
		done:            make(chan struct{}),
	}
}

// Start starts the offset manager
func (c *OffsetManager) Start() error {
	// Create offset directory if it doesn't exist
	if err := os.MkdirAll(c.offsetDir, 0755); err != nil {
		return fmt.Errorf("failed to create offset directory: %w", err)
	}

	// Load existing offsets from disk
	if err := c.loadOffsets(); err != nil {
		return fmt.Errorf("failed to load offsets: %w", err)
	}

	// Start periodic offset commits if auto-commit is enabled
	if c.autoCommit {
		go c.periodicCommit()
	}

	// Start offset compaction routine
	go c.periodicCompaction()

	return nil
}

// Stop stops the offset manager
func (c *OffsetManager) Stop() error {
	c.stopOnce.Do(func() { close(c.done) })
	// Perform final commit of all offsets
	return c.commitAllOffsets()
}

// CommitOffset commits an offset for a consumer group. If the replicated
// offsets topic exists and another broker coordinates this group, the request
// is proxied to that coordinator over gRPC (clients may talk to any broker).
func (c *OffsetManager) CommitOffset(groupID, topic string, partition int32, offset int64, metadata string) error {
	proxy, addr, err := c.broker.coordinatorRoute(groupID)
	if err != nil {
		return err
	}
	if proxy {
		return c.broker.replicationManager.brokerClient.CommitOffsetOnBroker(addr, groupID, topic, partition, offset, metadata)
	}
	return c.commitOffsetLocal(groupID, topic, partition, offset, metadata)
}

// commitOffsetLocal commits an offset on this broker (no proxying). When the
// replicated offsets topic exists, the commit is written as a keyed record to
// the group's offsets partition with acks=all; otherwise the legacy
// in-memory + JSON-file path is used.
func (c *OffsetManager) commitOffsetLocal(groupID, topic string, partition int32, offset int64, metadata string) error {
	if t, ok := c.offsetsTopic(); ok {
		return c.commitOffsetReplicated(t, groupID, topic, partition, offset, metadata)
	}
	return c.commitOffsetLegacy(groupID, topic, partition, offset, metadata)
}

// commitOffsetReplicated durably stores the commit in the offsets topic
// partition this group hashes to, then updates the in-memory cache. The keyed
// record (key = group\x00topic\x00partition) plus cleanup.policy=compact
// keeps exactly the latest commit per consumer position across restarts.
func (c *OffsetManager) commitOffsetReplicated(t *metadatapkg.Topic, groupID, topic string, partition int32, offset int64, metadata string) error {
	p := metadatapkg.CoordinatorPartition(groupID, t.NumPartitions)
	if err := c.ensureOffsetsPartitionLoaded(p); err != nil {
		return err
	}

	c.mu.Lock()
	leaderEpoch := c.getLeaderEpoch(topic, partition)
	c.mu.Unlock()

	now := time.Now()
	commit := &OffsetCommit{
		GroupID:     groupID,
		Topic:       topic,
		Partition:   partition,
		Offset:      offset,
		Timestamp:   now,
		Metadata:    metadata,
		LeaderEpoch: leaderEpoch,
	}
	value, err := json.Marshal(commit)
	if err != nil {
		return fmt.Errorf("failed to marshal offset commit: %w", err)
	}

	key := offsetRecordKey(groupID, topic, partition)
	if _, err := c.broker.ProduceRecord(metadatapkg.OffsetsTopicName, p, key, value, -1 /*acks=all*/, 5000, "", 0); err != nil {
		return fmt.Errorf("failed to replicate offset commit: %w", err)
	}

	c.mu.Lock()
	c.setOffsetLocked(groupID, topic, partition, &OffsetMetadata{
		Offset:      offset,
		LeaderEpoch: leaderEpoch,
		Timestamp:   now,
		Metadata:    metadata,
		CommitTime:  now,
	})
	c.mu.Unlock()
	return nil
}

// commitOffsetLegacy is the pre-replication path: in-memory cache plus a JSON
// file per partition. It remains in use when the offsets topic does not exist
// (standalone bootstrap, unit tests).
func (c *OffsetManager) commitOffsetLegacy(groupID, topic string, partition int32, offset int64, metadata string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Get current leader epoch
	leaderEpoch := c.getLeaderEpoch(topic, partition)

	// Update the offset
	now := time.Now()
	c.setOffsetLocked(groupID, topic, partition, &OffsetMetadata{
		Offset:      offset,
		LeaderEpoch: leaderEpoch,
		Timestamp:   now,
		Metadata:    metadata,
		CommitTime:  now,
	})

	// Create offset commit record
	commit := &OffsetCommit{
		GroupID:     groupID,
		Topic:       topic,
		Partition:   partition,
		Offset:      offset,
		Timestamp:   now,
		Metadata:    metadata,
		LeaderEpoch: leaderEpoch,
	}

	// Write to disk immediately for durability
	return c.writeOffsetCommit(commit)
}

// setOffsetLocked installs an offset in the in-memory cache. Caller holds c.mu.
func (c *OffsetManager) setOffsetLocked(groupID, topic string, partition int32, meta *OffsetMetadata) {
	if c.offsets[groupID] == nil {
		c.offsets[groupID] = make(map[string]map[int32]*OffsetMetadata)
	}
	if c.offsets[groupID][topic] == nil {
		c.offsets[groupID][topic] = make(map[int32]*OffsetMetadata)
	}
	c.offsets[groupID][topic][partition] = meta
}

// deleteOffsetLocked removes one cached offset, pruning empty maps. Caller
// holds c.mu.
func (c *OffsetManager) deleteOffsetLocked(groupID, topic string, partition int32) {
	topics, ok := c.offsets[groupID]
	if !ok {
		return
	}
	partitions, ok := topics[topic]
	if !ok {
		return
	}
	delete(partitions, partition)
	if len(partitions) == 0 {
		delete(topics, topic)
	}
	if len(topics) == 0 {
		delete(c.offsets, groupID)
	}
}

// offsetsTopic returns the replicated offsets topic metadata if it exists.
func (c *OffsetManager) offsetsTopic() (*metadatapkg.Topic, bool) {
	if c.broker == nil || c.broker.metadataStore == nil {
		return nil, false
	}
	return c.broker.metadataStore.GetTopic(metadatapkg.OffsetsTopicName)
}

// ensureOffsetsPartitionLoaded lazily rebuilds the in-memory cache for one
// partition of the offsets topic by replaying its log: records are applied in
// order (later wins) and an empty value is a tombstone. Replay happens the
// first time this coordinator serves a group hashing to the partition.
func (c *OffsetManager) ensureOffsetsPartitionLoaded(p int32) error {
	// First drop any partitions whose leadership we lost since loading them:
	// a coordinator that was demoted and later RE-promoted must replay the
	// records replicated while it was a follower instead of serving its
	// stale cache.
	c.invalidateUnledOffsetPartitions()

	c.mu.RLock()
	loaded := c.loadedPartitions[p]
	c.mu.RUnlock()
	if loaded {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.loadedPartitions[p] {
		return nil
	}

	plog, err := c.broker.getOrCreateLogForPartition(metadatapkg.OffsetsTopicName, p)
	if err != nil {
		return fmt.Errorf("failed to open offsets partition %d: %w", p, err)
	}

	base := plog.GetBaseOffset()
	leo := plog.GetLogEndOffset()
	for off := base; off < leo; {
		// ReadBatch returns only records that still exist (compaction holes
		// are skipped), as whole envelopes so we can recover the KEYS.
		envelopes, next, err := plog.ReadBatch(off, 1<<20)
		if err != nil {
			return fmt.Errorf("failed to replay offsets partition %d at offset %d: %w", p, off, err)
		}
		if len(envelopes) == 0 {
			if next <= off {
				break // no progress possible
			}
			off = next
			continue
		}
		for _, env := range envelopes {
			recOffset, key, value, derr := logpkg.DecodeRecord(env)
			if derr != nil {
				return fmt.Errorf("corrupt record in offsets partition %d: %w", p, derr)
			}
			c.applyOffsetRecordLocked(key, value)
			if recOffset+1 > off {
				off = recOffset + 1
			}
		}
		if next > off {
			off = next
		}
	}

	c.loadedPartitions[p] = true
	logger.Info("Replayed offsets partition into cache",
		zap.Int32("partition", p),
		zap.Int64("base_offset", base),
		zap.Int64("log_end_offset", leo))
	return nil
}

// invalidateUnledOffsetPartitions drops the loaded-state and cached offsets
// of every offsets-topic partition this broker no longer leads.
//
// loadedPartitions[p] means "partition p was replayed into the cache while
// this broker led it". If leadership moved away — even temporarily — records
// committed through the new leader were only replicated into our follower
// log, never applied to the cache. A broker that is later RE-promoted as
// leader of p must therefore replay p again before serving reads, or it
// would hand out stale offsets. Invalidation is cheap (it only iterates the
// loaded set) and is run both lazily (ensureOffsetsPartitionLoaded) and
// periodically (periodicCommit), so a re-promoted coordinator always replays
// before serving.
func (c *OffsetManager) invalidateUnledOffsetPartitions() {
	c.mu.RLock()
	loaded := make([]int32, 0, len(c.loadedPartitions))
	for p := range c.loadedPartitions {
		loaded = append(loaded, p)
	}
	c.mu.RUnlock()
	if len(loaded) == 0 {
		return
	}

	t, ok := c.offsetsTopic()
	if !ok {
		return
	}
	rm := c.broker.replicationManager
	if rm == nil {
		return
	}

	// Check leadership without holding c.mu (avoids lock-order coupling with
	// the replication manager's mutex).
	stale := make(map[int32]bool)
	for _, p := range loaded {
		if !rm.IsLeader(metadatapkg.OffsetsTopicName, p) {
			stale[p] = true
		}
	}
	if len(stale) == 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	invalidated := make([]int32, 0, len(stale))
	for p := range stale {
		if c.loadedPartitions[p] {
			delete(c.loadedPartitions, p)
			invalidated = append(invalidated, p)
		}
	}
	if len(invalidated) == 0 {
		return
	}
	// Purge cached offsets for every group coordinated through a stale
	// partition; the next access replays the partition log from scratch.
	for groupID := range c.offsets {
		if stale[metadatapkg.CoordinatorPartition(groupID, t.NumPartitions)] {
			delete(c.offsets, groupID)
		}
	}
	logger.Info("Invalidated offsets cache for partitions no longer led",
		zap.Int32s("partitions", invalidated))
}

// applyOffsetRecordLocked applies one replayed offsets-topic record to the
// cache: empty value = tombstone (delete), otherwise latest commit wins.
// Caller holds c.mu.
func (c *OffsetManager) applyOffsetRecordLocked(key, value []byte) {
	groupID, topic, partition, ok := parseOffsetRecordKey(key)
	if !ok {
		return // not an offset record (unknown key shape) — skip
	}
	if len(value) == 0 {
		c.deleteOffsetLocked(groupID, topic, partition)
		return
	}
	var commit OffsetCommit
	if err := json.Unmarshal(value, &commit); err != nil {
		logger.Warn("Skipping undecodable offset record",
			zap.String("group", groupID), zap.Error(err))
		return
	}
	c.setOffsetLocked(groupID, topic, partition, &OffsetMetadata{
		Offset:      commit.Offset,
		LeaderEpoch: commit.LeaderEpoch,
		Timestamp:   commit.Timestamp,
		Metadata:    commit.Metadata,
		CommitTime:  commit.Timestamp,
	})
}

// FetchOffset fetches the committed offset for a consumer group, proxying to
// the group's coordinator when this broker does not own the group.
func (c *OffsetManager) FetchOffset(groupID, topic string, partition int32) (int64, error) {
	proxy, addr, err := c.broker.coordinatorRoute(groupID)
	if err != nil {
		return -1, err
	}
	if proxy {
		return c.broker.replicationManager.brokerClient.FetchOffsetFromBroker(addr, groupID, topic, partition)
	}
	return c.fetchOffsetLocal(groupID, topic, partition)
}

// fetchOffsetLocal serves a fetch from the in-memory cache, replaying the
// group's offsets partition first if it has not been loaded yet.
func (c *OffsetManager) fetchOffsetLocal(groupID, topic string, partition int32) (int64, error) {
	if t, ok := c.offsetsTopic(); ok {
		p := metadatapkg.CoordinatorPartition(groupID, t.NumPartitions)
		if err := c.ensureOffsetsPartitionLoaded(p); err != nil {
			return -1, err
		}
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.offsets[groupID] == nil {
		return -1, fmt.Errorf("no offsets found for group %s", groupID)
	}

	if c.offsets[groupID][topic] == nil {
		return -1, fmt.Errorf("no offsets found for group %s, topic %s", groupID, topic)
	}

	offsetMeta, exists := c.offsets[groupID][topic][partition]
	if !exists || offsetMeta == nil {
		return -1, fmt.Errorf("no offset found for group %s, topic %s, partition %d", groupID, topic, partition)
	}

	return offsetMeta.Offset, nil
}

// GetGroupOffsets returns all offsets for a consumer group
func (c *OffsetManager) GetGroupOffsets(groupID string) (map[string]map[int32]int64, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	groupOffsets, exists := c.offsets[groupID]
	if !exists {
		return nil, fmt.Errorf("no offsets found for group %s", groupID)
	}

	// Create a copy to avoid race conditions
	result := make(map[string]map[int32]int64)
	for topic, partitions := range groupOffsets {
		result[topic] = make(map[int32]int64)
		for partition, offsetMeta := range partitions {
			if offsetMeta != nil {
				result[topic][partition] = offsetMeta.Offset
			}
		}
	}

	return result, nil
}

// DeleteGroupOffsets deletes all offsets for a consumer group. On the
// group's coordinator with the replicated offsets topic available, deletion
// is recorded as tombstones (empty values) so compaction eventually removes
// the commits and replays observe the deletion.
func (c *OffsetManager) DeleteGroupOffsets(groupID string) error {
	if t, ok := c.offsetsTopic(); ok && c.broker.isCoordinatorFor(groupID) {
		if err := c.tombstoneOffsets(t, groupID, ""); err != nil {
			return err
		}
		// Clean up any legacy on-disk state as well (best effort).
		os.RemoveAll(filepath.Join(c.offsetDir, groupID))
		os.Remove(filepath.Join(c.offsetDir, fmt.Sprintf("%s.json", groupID)))
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Remove from memory
	delete(c.offsets, groupID)

	// Remove from disk
	groupFile := filepath.Join(c.offsetDir, fmt.Sprintf("%s.json", groupID))
	return os.Remove(groupFile)
}

// DeleteTopicOffsets deletes all offsets for a specific topic in a group,
// both in memory and durably (tombstones in the offsets topic when
// replicated, files otherwise).
func (c *OffsetManager) DeleteTopicOffsets(groupID, topic string) error {
	if t, ok := c.offsetsTopic(); ok && c.broker.isCoordinatorFor(groupID) {
		if err := c.tombstoneOffsets(t, groupID, topic); err != nil {
			return err
		}
		os.RemoveAll(filepath.Join(c.offsetDir, groupID, topic))
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.offsets[groupID] != nil {
		delete(c.offsets[groupID], topic)
	}

	topicDir := filepath.Join(c.offsetDir, groupID, topic)
	if err := os.RemoveAll(topicDir); err != nil {
		return fmt.Errorf("failed to remove topic offset directory: %w", err)
	}
	return nil
}

// tombstoneOffsets writes empty-value (tombstone) records for every cached
// offset of the group — restricted to one topic when topicFilter is non-empty
// — into the group's offsets partition, then drops the cache entries.
func (c *OffsetManager) tombstoneOffsets(t *metadatapkg.Topic, groupID, topicFilter string) error {
	p := metadatapkg.CoordinatorPartition(groupID, t.NumPartitions)
	if err := c.ensureOffsetsPartitionLoaded(p); err != nil {
		return err
	}

	// Snapshot the affected keys.
	type tp struct {
		topic     string
		partition int32
	}
	var affected []tp
	c.mu.RLock()
	for topic, partitions := range c.offsets[groupID] {
		if topicFilter != "" && topic != topicFilter {
			continue
		}
		for partition := range partitions {
			affected = append(affected, tp{topic, partition})
		}
	}
	c.mu.RUnlock()

	for _, a := range affected {
		key := offsetRecordKey(groupID, a.topic, a.partition)
		if _, err := c.broker.ProduceRecord(metadatapkg.OffsetsTopicName, p, key, nil, -1, 5000, "", 0); err != nil {
			return fmt.Errorf("failed to write offset tombstone for %s/%s-%d: %w", groupID, a.topic, a.partition, err)
		}
	}

	c.mu.Lock()
	for _, a := range affected {
		c.deleteOffsetLocked(groupID, a.topic, a.partition)
	}
	c.mu.Unlock()
	return nil
}

// GetEarliestOffset returns the earliest available offset for a topic/partition
func (c *OffsetManager) GetEarliestOffset(topic string, partition int32) (int64, error) {
	// Get the log for the topic/partition
	log := c.broker.getLog(topic, partition)
	if log == nil {
		return 0, fmt.Errorf("log not found for topic %s, partition %d", topic, partition)
	}

	return log.GetBaseOffset(), nil
}

// GetLatestOffset returns the latest available offset for a topic/partition
func (c *OffsetManager) GetLatestOffset(topic string, partition int32) (int64, error) {
	// Get the log for the topic/partition
	log := c.broker.getLog(topic, partition)
	if log == nil {
		return 0, fmt.Errorf("log not found for topic %s, partition %d", topic, partition)
	}

	return log.GetLogEndOffset(), nil
}

// ResetOffset resets the offset for a consumer group to the earliest available offset
func (c *OffsetManager) ResetOffset(groupID, topic string, partition int32) error {
	earliestOffset, err := c.GetEarliestOffset(topic, partition)
	if err != nil {
		return fmt.Errorf("failed to get earliest offset: %w", err)
	}

	return c.CommitOffset(groupID, topic, partition, earliestOffset, "reset")
}

// writeOffsetCommit writes an offset commit to disk
func (c *OffsetManager) writeOffsetCommit(commit *OffsetCommit) error {
	// Create group directory if it doesn't exist
	groupDir := filepath.Join(c.offsetDir, commit.GroupID)
	if err := os.MkdirAll(groupDir, 0755); err != nil {
		return fmt.Errorf("failed to create group directory: %w", err)
	}

	// Create topic directory if it doesn't exist
	topicDir := filepath.Join(groupDir, commit.Topic)
	if err := os.MkdirAll(topicDir, 0755); err != nil {
		return fmt.Errorf("failed to create topic directory: %w", err)
	}

	// Write offset file atomically: write a temp file, fsync it, then
	// rename over the old one. A crash mid-commit leaves either the old or
	// the new offset — never a torn file.
	offsetFile := filepath.Join(topicDir, fmt.Sprintf("partition_%d.json", commit.Partition))

	data, err := json.Marshal(commit)
	if err != nil {
		return fmt.Errorf("failed to marshal offset commit: %w", err)
	}

	tmp, err := os.CreateTemp(topicDir, ".offset-*.tmp")
	if err != nil {
		return fmt.Errorf("failed to create temp offset file: %w", err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return fmt.Errorf("failed to write offset file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return fmt.Errorf("failed to sync offset file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("failed to close offset file: %w", err)
	}
	if err := os.Rename(tmpName, offsetFile); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("failed to rename offset file: %w", err)
	}

	return nil
}

// loadOffsets loads all offsets from disk into memory
func (c *OffsetManager) loadOffsets() error {
	// Clear existing offsets
	c.offsets = make(map[string]map[string]map[int32]*OffsetMetadata)

	// Read all group directories
	entries, err := os.ReadDir(c.offsetDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // Directory doesn't exist yet, which is fine
		}
		return fmt.Errorf("failed to read offset directory: %w", err)
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		groupID := entry.Name()
		groupDir := filepath.Join(c.offsetDir, groupID)

		// Read all topic directories
		topicEntries, err := os.ReadDir(groupDir)
		if err != nil {
			continue // Skip problematic groups
		}

		c.offsets[groupID] = make(map[string]map[int32]*OffsetMetadata)

		for _, topicEntry := range topicEntries {
			if !topicEntry.IsDir() {
				continue
			}

			topic := topicEntry.Name()
			topicDir := filepath.Join(groupDir, topic)

			// Read all partition files
			partitionEntries, err := os.ReadDir(topicDir)
			if err != nil {
				continue // Skip problematic topics
			}

			c.offsets[groupID][topic] = make(map[int32]*OffsetMetadata)

			for _, partitionEntry := range partitionEntries {
				if partitionEntry.IsDir() || filepath.Ext(partitionEntry.Name()) != ".json" {
					continue
				}

				partitionFile := filepath.Join(topicDir, partitionEntry.Name())
				data, err := os.ReadFile(partitionFile)
				if err != nil {
					continue // Skip problematic partitions
				}

				var commit OffsetCommit
				if err := json.Unmarshal(data, &commit); err != nil {
					continue // Skip corrupted files
				}

				// Convert to OffsetMetadata
				c.offsets[groupID][topic][commit.Partition] = &OffsetMetadata{
					Offset:      commit.Offset,
					LeaderEpoch: commit.LeaderEpoch,
					Timestamp:   commit.Timestamp,
					Metadata:    commit.Metadata,
					CommitTime:  commit.Timestamp,
				}

				// Track leader epochs
				if c.leaderEpochs[topic] == nil {
					c.leaderEpochs[topic] = make(map[int32]int32)
				}
				if commit.LeaderEpoch > c.leaderEpochs[topic][commit.Partition] {
					c.leaderEpochs[topic][commit.Partition] = commit.LeaderEpoch
				}
			}
		}
	}

	return nil
}

// commitAllOffsets commits all in-memory offsets to disk
func (c *OffsetManager) commitAllOffsets() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for groupID, topics := range c.offsets {
		for topic, partitions := range topics {
			for partition, offsetMeta := range partitions {
				if offsetMeta == nil {
					continue
				}

				commit := &OffsetCommit{
					GroupID:     groupID,
					Topic:       topic,
					Partition:   partition,
					Offset:      offsetMeta.Offset,
					Timestamp:   offsetMeta.Timestamp,
					Metadata:    offsetMeta.Metadata,
					LeaderEpoch: offsetMeta.LeaderEpoch,
				}

				if err := c.writeOffsetCommit(commit); err != nil {
					return fmt.Errorf("failed to commit offset for group %s, topic %s, partition %d: %w", groupID, topic, partition, err)
				}
			}
		}
	}

	return nil
}

// periodicCommit performs periodic commits of all offsets
func (c *OffsetManager) periodicCommit() {
	ticker := time.NewTicker(c.commitInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			// Drop cache state for offsets partitions this broker no longer
			// leads so a later re-promotion replays instead of serving stale
			// offsets.
			c.invalidateUnledOffsetPartitions()
			if err := c.commitAllOffsets(); err != nil {
				// Log error but continue
				logger.Warn("Failed to commit offsets", zap.Error(err))
			}
		}
	}
}

// OffsetSnapshot returns a copy of all committed offsets:
// group -> topic -> partition -> offset. Used for lag metrics.
func (c *OffsetManager) OffsetSnapshot() map[string]map[string]map[int32]int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	snapshot := make(map[string]map[string]map[int32]int64, len(c.offsets))
	for groupID, topics := range c.offsets {
		snapshot[groupID] = make(map[string]map[int32]int64, len(topics))
		for topic, partitions := range topics {
			snapshot[groupID][topic] = make(map[int32]int64, len(partitions))
			for partition, meta := range partitions {
				if meta != nil {
					snapshot[groupID][topic][partition] = meta.Offset
				}
			}
		}
	}
	return snapshot
}

// GetOffsetStats returns statistics about offset management
func (c *OffsetManager) GetOffsetStats() map[string]interface{} {
	c.mu.RLock()
	defer c.mu.RUnlock()

	stats := make(map[string]interface{})

	totalGroups := len(c.offsets)
	totalTopics := 0
	totalPartitions := 0

	for _, topics := range c.offsets {
		totalTopics += len(topics)
		for _, partitions := range topics {
			totalPartitions += len(partitions)
		}
	}

	stats["total_groups"] = totalGroups
	stats["total_topics"] = totalTopics
	stats["total_partitions"] = totalPartitions
	stats["auto_commit"] = c.autoCommit
	stats["commit_interval"] = c.commitInterval.String()
	stats["retention_time"] = c.retentionTime.String()
	stats["compaction_interval"] = c.compactInterval.String()
	stats["last_compaction"] = c.lastCompaction.Format(time.RFC3339)

	return stats
}

// getLeaderEpoch returns the current leader epoch for a topic/partition
func (c *OffsetManager) getLeaderEpoch(topic string, partition int32) int32 {
	if c.leaderEpochs[topic] == nil {
		c.leaderEpochs[topic] = make(map[int32]int32)
	}
	return c.leaderEpochs[topic][partition]
}

// UpdateLeaderEpoch updates the leader epoch for a topic/partition
func (c *OffsetManager) UpdateLeaderEpoch(topic string, partition int32, epoch int32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.leaderEpochs[topic] == nil {
		c.leaderEpochs[topic] = make(map[int32]int32)
	}
	c.leaderEpochs[topic][partition] = epoch
}

// periodicCompaction performs periodic compaction of old offsets
func (c *OffsetManager) periodicCompaction() {
	ticker := time.NewTicker(c.compactInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			if err := c.compactOffsets(); err != nil {
				logger.Warn("Failed to compact offsets", zap.Error(err))
			}
		}
	}
}

// compactOffsets removes expired offsets based on retention policy
func (c *OffsetManager) compactOffsets() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	expiredCount := 0

	// Iterate through all offsets and remove expired ones
	for groupID, topics := range c.offsets {
		for topic, partitions := range topics {
			for partition, offsetMeta := range partitions {
				if offsetMeta == nil {
					continue
				}

				// Check if offset has expired
				if now.Sub(offsetMeta.CommitTime) > c.retentionTime {
					delete(partitions, partition)
					expiredCount++

					// Remove from disk
					groupDir := filepath.Join(c.offsetDir, groupID)
					topicDir := filepath.Join(groupDir, topic)
					offsetFile := filepath.Join(topicDir, fmt.Sprintf("partition_%d.json", partition))
					os.Remove(offsetFile)
				}
			}

			// Remove topic if no partitions left
			if len(partitions) == 0 {
				delete(topics, topic)
			}
		}

		// Remove group if no topics left
		if len(topics) == 0 {
			delete(c.offsets, groupID)
		}
	}

	c.lastCompaction = now
	if expiredCount > 0 {
		logger.Debug("Compacted expired offsets", zap.Int("count", expiredCount))
	}

	return nil
}

// FetchOffsetWithMetadata fetches the full offset metadata for a consumer group
func (c *OffsetManager) FetchOffsetWithMetadata(groupID, topic string, partition int32) (*OffsetMetadata, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.offsets[groupID] == nil {
		return nil, fmt.Errorf("no offsets found for group %s", groupID)
	}

	if c.offsets[groupID][topic] == nil {
		return nil, fmt.Errorf("no offsets found for group %s, topic %s", groupID, topic)
	}

	offsetMeta, exists := c.offsets[groupID][topic][partition]
	if !exists || offsetMeta == nil {
		return nil, fmt.Errorf("no offset found for group %s, topic %s, partition %d", groupID, topic, partition)
	}

	// Return a copy to avoid race conditions
	copy := *offsetMeta
	return &copy, nil
}

// SetRetentionTime updates the offset retention time
func (c *OffsetManager) SetRetentionTime(duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.retentionTime = duration
}

// SetCompactInterval updates the compaction interval
func (c *OffsetManager) SetCompactInterval(duration time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.compactInterval = duration
}
