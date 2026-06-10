package metadata

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"sync"

	"github.com/prashanth8983/gofka/pkg/logger"
	"go.uber.org/zap"
)

// Recognized per-topic configuration keys.
const (
	// ConfigRetentionMs is the maximum time a log segment is retained before
	// it becomes eligible for deletion (cleanup.policy=delete).
	ConfigRetentionMs = "retention.ms"
	// ConfigRetentionBytes is the maximum size of a partition's log before
	// old segments become eligible for deletion.
	ConfigRetentionBytes = "retention.bytes"
	// ConfigSegmentBytes is the maximum size of a single log segment file.
	ConfigSegmentBytes = "segment.bytes"
	// ConfigCleanupPolicy selects the log cleanup strategy: "delete" or "compact".
	ConfigCleanupPolicy = "cleanup.policy"
	// ConfigMinInsyncReplicas is the minimum number of in-sync replicas
	// required to acknowledge a produce with acks=all.
	ConfigMinInsyncReplicas = "min.insync.replicas"
	// ConfigMaxMessageBytes is the largest record batch size allowed for the topic.
	ConfigMaxMessageBytes = "max.message.bytes"
	// ConfigRemoteStorageEnable offloads closed segments to the remote tier.
	ConfigRemoteStorageEnable = "remote.storage.enable"
	// ConfigLocalRetentionMs bounds how long closed segments stay on local
	// disk when remote storage is enabled (they remain readable from the
	// remote tier up to retention.ms).
	ConfigLocalRetentionMs = "local.retention.ms"
	// ConfigLocalRetentionBytes bounds local disk usage when remote storage
	// is enabled.
	ConfigLocalRetentionBytes = "local.retention.bytes"
)

// TxnTopicName is the internal compacted topic holding transaction state.
const TxnTopicName = "__gofka_txn"

// DefaultTxnTopicPartitions is the default partition count for the internal
// transaction-state topic.
const DefaultTxnTopicPartitions int32 = 8

// Valid values for ConfigCleanupPolicy.
const (
	CleanupPolicyDelete  = "delete"
	CleanupPolicyCompact = "compact"
)

// Coordinator/offsets-topic constants.
const (
	// OffsetsTopicName is the internal topic used to store consumer group
	// offsets and group coordination state.
	OffsetsTopicName = "__gofka_offsets"
)

// DefaultOffsetsTopicPartitions is the default partition count for the
// internal offsets topic.
const DefaultOffsetsTopicPartitions int32 = 8

// numericConfigKeys are the recognized keys whose values must parse as int64.
var numericConfigKeys = map[string]bool{
	ConfigRetentionMs:         true,
	ConfigRetentionBytes:      true,
	ConfigSegmentBytes:        true,
	ConfigMinInsyncReplicas:   true,
	ConfigMaxMessageBytes:     true,
	ConfigLocalRetentionMs:    true,
	ConfigLocalRetentionBytes: true,
}

// Broker represents the metadata for a Gofka broker.
type Broker struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
	// Rack is the broker's failure domain (datacenter rack, AZ). Used for
	// rack-aware replica placement and closest-replica consumer fetch.
	Rack string `json:"rack,omitempty"`
}

// Topic represents the metadata for a Gofka topic.
type Topic struct {
	Name              string            `json:"name"`
	NumPartitions     int32             `json:"num_partitions"`
	ReplicationFactor int32             `json:"replication_factor"`
	Config            map[string]string `json:"config"`
}

// ConfigInt64 returns the topic config value for key parsed as int64, or def
// if the key is absent or its value does not parse.
func (t *Topic) ConfigInt64(key string, def int64) int64 {
	if t == nil || t.Config == nil {
		return def
	}
	raw, ok := t.Config[key]
	if !ok {
		return def
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return def
	}
	return v
}

// ConfigString returns the topic config value for key, or def if absent.
func (t *Topic) ConfigString(key, def string) string {
	if t == nil || t.Config == nil {
		return def
	}
	if v, ok := t.Config[key]; ok {
		return v
	}
	return def
}

// ValidateTopicConfig validates a per-topic configuration map. It rejects
// unknown keys, non-numeric values for numeric keys, and invalid
// cleanup.policy values. A nil or empty map is valid.
func ValidateTopicConfig(cfg map[string]string) error {
	for key, value := range cfg {
		switch {
		case numericConfigKeys[key]:
			if _, err := strconv.ParseInt(value, 10, 64); err != nil {
				return fmt.Errorf("invalid value %q for config %q: must be an integer", value, key)
			}
		case key == ConfigRemoteStorageEnable:
			if value != "true" && value != "false" {
				return fmt.Errorf("invalid value %q for config %q: must be true or false", value, key)
			}
		case key == ConfigCleanupPolicy:
			if value != CleanupPolicyDelete && value != CleanupPolicyCompact {
				return fmt.Errorf("invalid value %q for config %q: must be %q or %q",
					value, ConfigCleanupPolicy, CleanupPolicyDelete, CleanupPolicyCompact)
			}
		default:
			return fmt.Errorf("unknown topic config key: %q", key)
		}
	}
	return nil
}

// CoordinatorPartition returns the partition of the offsets topic that acts
// as coordinator for the given consumer group: FNV-1a 32-bit hash of groupID
// modulo numPartitions. Returns 0 if numPartitions <= 0.
func CoordinatorPartition(groupID string, numPartitions int32) int32 {
	if numPartitions <= 0 {
		return 0
	}
	h := fnv.New32a()
	h.Write([]byte(groupID))
	return int32(h.Sum32() % uint32(numPartitions))
}

// Partition represents the metadata for a Gofka partition.
//
// LeaderEpoch increases monotonically on every leadership change and is used
// to fence stale (zombie) leaders: replication requests carry the epoch and
// are rejected if it does not match. ISR is the set of broker IDs considered
// in sync with the leader, as last reported by the leader to the controller.
type Partition struct {
	TopicName   string   `json:"topic_name"`
	ID          int32    `json:"id"`
	Leader      string   `json:"leader"`
	Replicas    []string `json:"replicas"`
	LeaderEpoch int32    `json:"leader_epoch"`
	ISR         []string `json:"isr"`
}

// MetadataStore manages the cluster metadata.
type MetadataStore struct {
	mu         sync.RWMutex
	brokers    map[string]*Broker
	topics     map[string]*Topic
	partitions map[string]map[int32]*Partition // topic -> partition ID -> Partition
}

// NewMetadataStore creates a new MetadataStore instance.
func NewMetadataStore() *MetadataStore {
	return &MetadataStore{
		brokers:    make(map[string]*Broker),
		topics:     make(map[string]*Topic),
		partitions: make(map[string]map[int32]*Partition),
	}
}

// AddBroker adds a broker to the metadata store.
func (ms *MetadataStore) AddBroker(broker *Broker) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.brokers[broker.ID] = broker
}

// GetBroker gets a broker from the metadata store.
func (ms *MetadataStore) GetBroker(id string) (*Broker, bool) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	broker, ok := ms.brokers[id]
	return broker, ok
}

// AddTopic adds a topic to the metadata store.
func (ms *MetadataStore) AddTopic(topic *Topic) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.topics[topic.Name] = topic
	ms.partitions[topic.Name] = make(map[int32]*Partition)
}

// GetTopic gets a topic from the metadata store.
func (ms *MetadataStore) GetTopic(name string) (*Topic, bool) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	topic, ok := ms.topics[name]
	return topic, ok
}

// AddPartition adds a partition to the metadata store.
func (ms *MetadataStore) AddPartition(partition *Partition) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if _, ok := ms.partitions[partition.TopicName]; !ok {
		ms.partitions[partition.TopicName] = make(map[int32]*Partition)
	}
	ms.partitions[partition.TopicName][partition.ID] = partition
}

// GetPartition gets a partition from the metadata store.
func (ms *MetadataStore) GetPartition(topicName string, partitionID int32) (*Partition, bool) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	if partitions, ok := ms.partitions[topicName]; ok {
		partition, ok := partitions[partitionID]
		return partition, ok
	}
	return nil, false
}

// GetBrokers returns all brokers in the metadata store.
func (ms *MetadataStore) GetBrokers() []*Broker {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	brokers := make([]*Broker, 0, len(ms.brokers))
	for _, broker := range ms.brokers {
		brokers = append(brokers, broker)
	}
	return brokers
}

// GetTopics returns all topics in the metadata store.
func (ms *MetadataStore) GetTopics() []*Topic {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	topics := make([]*Topic, 0, len(ms.topics))
	for _, topic := range ms.topics {
		topics = append(topics, topic)
	}
	return topics
}

// GetPartitions returns all partitions for a given topic.
func (ms *MetadataStore) GetPartitions(topicName string) []*Partition {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	if partitions, ok := ms.partitions[topicName]; ok {
		parts := make([]*Partition, 0, len(partitions))
		for _, part := range partitions {
			parts = append(parts, part)
		}
		return parts
	}
	return nil
}

// RemoveBroker removes a broker from the metadata store.
func (ms *MetadataStore) RemoveBroker(id string) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	delete(ms.brokers, id)
}

// UpdatePartition replaces a partition's metadata (leader, epoch, ISR).
func (ms *MetadataStore) UpdatePartition(partition *Partition) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if _, ok := ms.partitions[partition.TopicName]; !ok {
		ms.partitions[partition.TopicName] = make(map[int32]*Partition)
	}
	ms.partitions[partition.TopicName][partition.ID] = partition
}

// UpdateTopic replaces the stored topic's Config and ReplicationFactor.
// It returns an error if the topic does not exist. NumPartitions is not
// changed (partition count changes go through add_partition).
func (ms *MetadataStore) UpdateTopic(topic *Topic) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return ms.updateTopicLocked(topic)
}

func (ms *MetadataStore) updateTopicLocked(topic *Topic) error {
	existing, ok := ms.topics[topic.Name]
	if !ok {
		return fmt.Errorf("topic %q does not exist", topic.Name)
	}
	// Replace the stored pointer rather than mutating in place: callers of
	// GetTopic hold *Topic pointers and read them without the store lock, so
	// in-place mutation would race. Old pointers keep seeing a consistent
	// (stale) snapshot.
	updated := *existing
	updated.Config = topic.Config
	if topic.ReplicationFactor != 0 {
		updated.ReplicationFactor = topic.ReplicationFactor
	}
	ms.topics[topic.Name] = &updated
	return nil
}

// RemoveTopic deletes a topic and all of its partitions from the store.
// Removing a non-existent topic is a no-op.
func (ms *MetadataStore) RemoveTopic(name string) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.removeTopicLocked(name)
}

func (ms *MetadataStore) removeTopicLocked(name string) {
	delete(ms.topics, name)
	delete(ms.partitions, name)
}

// Command represents a command to be applied to the metadata store.
type Command struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// ToBytes returns the byte representation of the command.
// Returns nil if marshaling fails.
func (c *Command) ToBytes() []byte {
	data, err := json.Marshal(c)
	if err != nil {
		logger.Error("Failed to marshal command", zap.Error(err))
		return nil
	}
	return data
}

// NewCommand creates a new Command.
func NewCommand(cmdType string, data interface{}) (*Command, error) {
	dataBytes, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal command data: %w", err)
	}
	return &Command{
		Type: cmdType,
		Data: dataBytes,
	}, nil
}

// ApplyCommand applies a command to the metadata store.
func (ms *MetadataStore) ApplyCommand(cmd *Command) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	switch cmd.Type {
	case "add_broker":
		var broker Broker
		if err := json.Unmarshal(cmd.Data, &broker); err != nil {
			return fmt.Errorf("failed to unmarshal broker data: %w", err)
		}
		ms.brokers[broker.ID] = &broker
	case "add_topic":
		var topic Topic
		if err := json.Unmarshal(cmd.Data, &topic); err != nil {
			return fmt.Errorf("failed to unmarshal topic data: %w", err)
		}
		ms.topics[topic.Name] = &topic
		ms.partitions[topic.Name] = make(map[int32]*Partition)
	case "add_partition":
		var partition Partition
		if err := json.Unmarshal(cmd.Data, &partition); err != nil {
			return fmt.Errorf("failed to unmarshal partition data: %w", err)
		}
		if _, ok := ms.partitions[partition.TopicName]; !ok {
			ms.partitions[partition.TopicName] = make(map[int32]*Partition)
		}
		ms.partitions[partition.TopicName][partition.ID] = &partition
	case "update_partition":
		var partition Partition
		if err := json.Unmarshal(cmd.Data, &partition); err != nil {
			return fmt.Errorf("failed to unmarshal partition data: %w", err)
		}
		if _, ok := ms.partitions[partition.TopicName]; !ok {
			ms.partitions[partition.TopicName] = make(map[int32]*Partition)
		}
		ms.partitions[partition.TopicName][partition.ID] = &partition
	case "remove_broker":
		var broker Broker
		if err := json.Unmarshal(cmd.Data, &broker); err != nil {
			return fmt.Errorf("failed to unmarshal broker data: %w", err)
		}
		delete(ms.brokers, broker.ID)
	case "update_topic":
		var topic Topic
		if err := json.Unmarshal(cmd.Data, &topic); err != nil {
			return fmt.Errorf("failed to unmarshal topic data: %w", err)
		}
		if err := ms.updateTopicLocked(&topic); err != nil {
			return err
		}
	case "remove_topic":
		var topic Topic
		if err := json.Unmarshal(cmd.Data, &topic); err != nil {
			return fmt.Errorf("failed to unmarshal topic data: %w", err)
		}
		ms.removeTopicLocked(topic.Name)
	default:
		return fmt.Errorf("unknown command type: %s", cmd.Type)
	}
	return nil
}

// Snapshot returns a snapshot of the metadata store.
func (ms *MetadataStore) Snapshot() ([]byte, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()

	data := struct {
		Brokers    map[string]*Broker
		Topics     map[string]*Topic
		Partitions map[string]map[int32]*Partition
	}{
		Brokers:    ms.brokers,
		Topics:     ms.topics,
		Partitions: ms.partitions,
	}

	return json.Marshal(data)
}

// Restore restores the metadata store from a snapshot.
func (ms *MetadataStore) Restore(data []byte) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()

	var restoredData struct {
		Brokers    map[string]*Broker
		Topics     map[string]*Topic
		Partitions map[string]map[int32]*Partition
	}

	if err := json.Unmarshal(data, &restoredData); err != nil {
		return fmt.Errorf("failed to unmarshal snapshot data: %w", err)
	}

	ms.brokers = restoredData.Brokers
	ms.topics = restoredData.Topics
	ms.partitions = restoredData.Partitions

	return nil
}
