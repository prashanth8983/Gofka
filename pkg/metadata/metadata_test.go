package metadata

import (
	"encoding/json"
	"reflect"
	"testing"
)

// applyJSON marshals data into a Command of the given type and applies it,
// exercising the same JSON round-trip the Raft log uses.
func applyJSON(t *testing.T, ms *MetadataStore, cmdType string, data interface{}) error {
	t.Helper()
	cmd, err := NewCommand(cmdType, data)
	if err != nil {
		t.Fatalf("NewCommand(%s): %v", cmdType, err)
	}
	// Round-trip the envelope through bytes as the Raft FSM would.
	raw := cmd.ToBytes()
	if raw == nil {
		t.Fatalf("Command.ToBytes returned nil for %s", cmdType)
	}
	var decoded Command
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal command envelope: %v", err)
	}
	return ms.ApplyCommand(&decoded)
}

func mustApply(t *testing.T, ms *MetadataStore, cmdType string, data interface{}) {
	t.Helper()
	if err := applyJSON(t, ms, cmdType, data); err != nil {
		t.Fatalf("ApplyCommand(%s): %v", cmdType, err)
	}
}

func TestApplyCommandAddBroker(t *testing.T) {
	ms := NewMetadataStore()
	mustApply(t, ms, "add_broker", &Broker{ID: "b1", Addr: "localhost:9092"})

	broker, ok := ms.GetBroker("b1")
	if !ok {
		t.Fatal("broker b1 not found after add_broker")
	}
	if broker.Addr != "localhost:9092" {
		t.Errorf("broker addr = %q, want %q", broker.Addr, "localhost:9092")
	}
}

func TestApplyCommandRemoveBroker(t *testing.T) {
	ms := NewMetadataStore()
	mustApply(t, ms, "add_broker", &Broker{ID: "b1", Addr: "localhost:9092"})
	mustApply(t, ms, "remove_broker", &Broker{ID: "b1"})

	if _, ok := ms.GetBroker("b1"); ok {
		t.Fatal("broker b1 still present after remove_broker")
	}
	if got := len(ms.GetBrokers()); got != 0 {
		t.Errorf("GetBrokers len = %d, want 0", got)
	}
}

func TestApplyCommandAddTopic(t *testing.T) {
	ms := NewMetadataStore()
	topic := &Topic{
		Name:              "events",
		NumPartitions:     3,
		ReplicationFactor: 2,
		Config: map[string]string{
			ConfigRetentionMs:   "604800000",
			ConfigCleanupPolicy: CleanupPolicyDelete,
		},
	}
	mustApply(t, ms, "add_topic", topic)

	got, ok := ms.GetTopic("events")
	if !ok {
		t.Fatal("topic events not found after add_topic")
	}
	if got.NumPartitions != 3 || got.ReplicationFactor != 2 {
		t.Errorf("topic = %+v, want NumPartitions=3 ReplicationFactor=2", got)
	}
	if !reflect.DeepEqual(got.Config, topic.Config) {
		t.Errorf("topic config = %v, want %v (config must survive JSON round-trip)", got.Config, topic.Config)
	}
	// add_topic initializes the partition map for the topic.
	if parts := ms.GetPartitions("events"); len(parts) != 0 {
		t.Errorf("expected no partitions yet, got %d", len(parts))
	}
}

func TestApplyCommandAddAndUpdatePartition(t *testing.T) {
	ms := NewMetadataStore()
	mustApply(t, ms, "add_topic", &Topic{Name: "events", NumPartitions: 1, ReplicationFactor: 3})
	mustApply(t, ms, "add_partition", &Partition{
		TopicName:   "events",
		ID:          0,
		Leader:      "b1",
		Replicas:    []string{"b1", "b2", "b3"},
		LeaderEpoch: 1,
		ISR:         []string{"b1", "b2", "b3"},
	})

	p, ok := ms.GetPartition("events", 0)
	if !ok {
		t.Fatal("partition events/0 not found after add_partition")
	}
	if p.Leader != "b1" || p.LeaderEpoch != 1 {
		t.Errorf("partition = %+v, want Leader=b1 LeaderEpoch=1", p)
	}

	// update_partition replaces leader, epoch and ISR (leader failover).
	mustApply(t, ms, "update_partition", &Partition{
		TopicName:   "events",
		ID:          0,
		Leader:      "b2",
		Replicas:    []string{"b1", "b2", "b3"},
		LeaderEpoch: 2,
		ISR:         []string{"b2", "b3"},
	})

	p, ok = ms.GetPartition("events", 0)
	if !ok {
		t.Fatal("partition events/0 not found after update_partition")
	}
	if p.Leader != "b2" {
		t.Errorf("leader = %q, want b2", p.Leader)
	}
	if p.LeaderEpoch != 2 {
		t.Errorf("leader epoch = %d, want 2", p.LeaderEpoch)
	}
	if !reflect.DeepEqual(p.ISR, []string{"b2", "b3"}) {
		t.Errorf("ISR = %v, want [b2 b3]", p.ISR)
	}
}

func TestApplyCommandUpdateTopic(t *testing.T) {
	ms := NewMetadataStore()
	mustApply(t, ms, "add_topic", &Topic{
		Name:              "events",
		NumPartitions:     2,
		ReplicationFactor: 1,
		Config:            map[string]string{ConfigRetentionMs: "1000"},
	})

	mustApply(t, ms, "update_topic", &Topic{
		Name:              "events",
		ReplicationFactor: 3,
		Config: map[string]string{
			ConfigRetentionMs:   "2000",
			ConfigCleanupPolicy: CleanupPolicyCompact,
		},
	})

	got, ok := ms.GetTopic("events")
	if !ok {
		t.Fatal("topic events not found after update_topic")
	}
	if got.ReplicationFactor != 3 {
		t.Errorf("replication factor = %d, want 3", got.ReplicationFactor)
	}
	if got.NumPartitions != 2 {
		t.Errorf("num partitions = %d, want 2 (update_topic must not change partition count)", got.NumPartitions)
	}
	wantCfg := map[string]string{
		ConfigRetentionMs:   "2000",
		ConfigCleanupPolicy: CleanupPolicyCompact,
	}
	if !reflect.DeepEqual(got.Config, wantCfg) {
		t.Errorf("config = %v, want %v", got.Config, wantCfg)
	}
}

func TestApplyCommandUpdateTopicNotFound(t *testing.T) {
	ms := NewMetadataStore()
	err := applyJSON(t, ms, "update_topic", &Topic{Name: "missing"})
	if err == nil {
		t.Fatal("update_topic on missing topic: expected error, got nil")
	}
}

func TestUpdateTopicMethod(t *testing.T) {
	ms := NewMetadataStore()
	ms.AddTopic(&Topic{Name: "t", NumPartitions: 1, ReplicationFactor: 1})

	if err := ms.UpdateTopic(&Topic{Name: "t", Config: map[string]string{ConfigSegmentBytes: "1048576"}}); err != nil {
		t.Fatalf("UpdateTopic: %v", err)
	}
	got, _ := ms.GetTopic("t")
	if got.Config[ConfigSegmentBytes] != "1048576" {
		t.Errorf("config = %v, want segment.bytes=1048576", got.Config)
	}
	if got.ReplicationFactor != 1 {
		t.Errorf("replication factor = %d, want 1 (zero RF in update must keep existing)", got.ReplicationFactor)
	}

	if err := ms.UpdateTopic(&Topic{Name: "nope"}); err == nil {
		t.Fatal("UpdateTopic on missing topic: expected error, got nil")
	}
}

func TestApplyCommandRemoveTopic(t *testing.T) {
	ms := NewMetadataStore()
	mustApply(t, ms, "add_topic", &Topic{Name: "events", NumPartitions: 2, ReplicationFactor: 1})
	mustApply(t, ms, "add_partition", &Partition{TopicName: "events", ID: 0, Leader: "b1"})
	mustApply(t, ms, "add_partition", &Partition{TopicName: "events", ID: 1, Leader: "b1"})
	// Unrelated topic must survive.
	mustApply(t, ms, "add_topic", &Topic{Name: "other", NumPartitions: 1, ReplicationFactor: 1})
	mustApply(t, ms, "add_partition", &Partition{TopicName: "other", ID: 0, Leader: "b1"})

	mustApply(t, ms, "remove_topic", &Topic{Name: "events"})

	if _, ok := ms.GetTopic("events"); ok {
		t.Fatal("topic events still present after remove_topic")
	}
	if parts := ms.GetPartitions("events"); parts != nil {
		t.Errorf("partitions for removed topic = %v, want nil", parts)
	}
	if _, ok := ms.GetPartition("events", 0); ok {
		t.Error("partition events/0 still present after remove_topic")
	}
	if _, ok := ms.GetTopic("other"); !ok {
		t.Error("unrelated topic removed by remove_topic")
	}
	if len(ms.GetPartitions("other")) != 1 {
		t.Error("unrelated topic's partitions removed by remove_topic")
	}
}

func TestRemoveTopicMethod(t *testing.T) {
	ms := NewMetadataStore()
	ms.AddTopic(&Topic{Name: "t", NumPartitions: 1, ReplicationFactor: 1})
	ms.AddPartition(&Partition{TopicName: "t", ID: 0, Leader: "b1"})

	ms.RemoveTopic("t")
	if _, ok := ms.GetTopic("t"); ok {
		t.Fatal("topic still present after RemoveTopic")
	}
	if _, ok := ms.GetPartition("t", 0); ok {
		t.Fatal("partition still present after RemoveTopic")
	}

	// Removing a non-existent topic is a no-op and must not panic.
	ms.RemoveTopic("does-not-exist")
}

func TestApplyCommandUnknownType(t *testing.T) {
	ms := NewMetadataStore()
	if err := ms.ApplyCommand(&Command{Type: "bogus", Data: []byte("{}")}); err == nil {
		t.Fatal("expected error for unknown command type")
	}
}

func TestValidateTopicConfig(t *testing.T) {
	valid := []map[string]string{
		nil,
		{},
		{ConfigRetentionMs: "604800000"},
		{ConfigRetentionBytes: "-1"},
		{ConfigSegmentBytes: "1073741824"},
		{ConfigCleanupPolicy: CleanupPolicyDelete},
		{ConfigCleanupPolicy: CleanupPolicyCompact},
		{ConfigMinInsyncReplicas: "2"},
		{ConfigMaxMessageBytes: "1048576"},
		{
			ConfigRetentionMs:       "1000",
			ConfigRetentionBytes:    "2000",
			ConfigSegmentBytes:      "3000",
			ConfigCleanupPolicy:     CleanupPolicyDelete,
			ConfigMinInsyncReplicas: "1",
			ConfigMaxMessageBytes:   "4000",
		},
	}
	for i, cfg := range valid {
		if err := ValidateTopicConfig(cfg); err != nil {
			t.Errorf("valid[%d] %v: unexpected error: %v", i, cfg, err)
		}
	}

	invalid := []map[string]string{
		{"unknown.key": "1"},
		{"Retention.Ms": "1"}, // keys are case-sensitive
		{ConfigRetentionMs: "abc"},
		{ConfigRetentionMs: ""},
		{ConfigRetentionBytes: "12.5"},
		{ConfigSegmentBytes: "1GB"},
		{ConfigMinInsyncReplicas: "two"},
		{ConfigMaxMessageBytes: "0x10"},
		{ConfigCleanupPolicy: "purge"},
		{ConfigCleanupPolicy: ""},
		{ConfigCleanupPolicy: "Delete"},
		{ConfigRetentionMs: "1000", "bad.key": "x"},
	}
	for i, cfg := range invalid {
		if err := ValidateTopicConfig(cfg); err == nil {
			t.Errorf("invalid[%d] %v: expected error, got nil", i, cfg)
		}
	}
}

func TestTopicConfigAccessors(t *testing.T) {
	topic := &Topic{
		Name: "t",
		Config: map[string]string{
			ConfigRetentionMs:   "12345",
			ConfigCleanupPolicy: CleanupPolicyCompact,
			ConfigSegmentBytes:  "not-a-number",
		},
	}

	if got := topic.ConfigInt64(ConfigRetentionMs, 99); got != 12345 {
		t.Errorf("ConfigInt64(retention.ms) = %d, want 12345", got)
	}
	if got := topic.ConfigInt64(ConfigRetentionBytes, -1); got != -1 {
		t.Errorf("ConfigInt64(missing key) = %d, want default -1", got)
	}
	if got := topic.ConfigInt64(ConfigSegmentBytes, 777); got != 777 {
		t.Errorf("ConfigInt64(unparseable value) = %d, want default 777", got)
	}
	if got := topic.ConfigString(ConfigCleanupPolicy, CleanupPolicyDelete); got != CleanupPolicyCompact {
		t.Errorf("ConfigString(cleanup.policy) = %q, want compact", got)
	}
	if got := topic.ConfigString(ConfigMaxMessageBytes, "1048576"); got != "1048576" {
		t.Errorf("ConfigString(missing key) = %q, want default", got)
	}

	// Nil config map falls back to defaults.
	empty := &Topic{Name: "e"}
	if got := empty.ConfigInt64(ConfigRetentionMs, 42); got != 42 {
		t.Errorf("ConfigInt64 on nil config = %d, want 42", got)
	}
	if got := empty.ConfigString(ConfigCleanupPolicy, CleanupPolicyDelete); got != CleanupPolicyDelete {
		t.Errorf("ConfigString on nil config = %q, want delete", got)
	}

	// Nil receiver also falls back to defaults.
	var nilTopic *Topic
	if got := nilTopic.ConfigInt64(ConfigRetentionMs, 7); got != 7 {
		t.Errorf("ConfigInt64 on nil topic = %d, want 7", got)
	}
	if got := nilTopic.ConfigString(ConfigCleanupPolicy, "delete"); got != "delete" {
		t.Errorf("ConfigString on nil topic = %q, want delete", got)
	}
}

func TestSnapshotRestore(t *testing.T) {
	ms := NewMetadataStore()
	ms.AddBroker(&Broker{ID: "b1", Addr: "host1:9092"})
	ms.AddBroker(&Broker{ID: "b2", Addr: "host2:9092"})
	ms.AddTopic(&Topic{
		Name:              "events",
		NumPartitions:     1,
		ReplicationFactor: 2,
		Config: map[string]string{
			ConfigRetentionMs:   "604800000",
			ConfigCleanupPolicy: CleanupPolicyCompact,
		},
	})
	ms.AddPartition(&Partition{
		TopicName:   "events",
		ID:          0,
		Leader:      "b1",
		Replicas:    []string{"b1", "b2"},
		LeaderEpoch: 7,
		ISR:         []string{"b1", "b2"},
	})

	snap, err := ms.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	restored := NewMetadataStore()
	if err := restored.Restore(snap); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	if _, ok := restored.GetBroker("b2"); !ok {
		t.Error("broker b2 missing after restore")
	}

	topic, ok := restored.GetTopic("events")
	if !ok {
		t.Fatal("topic events missing after restore")
	}
	wantCfg := map[string]string{
		ConfigRetentionMs:   "604800000",
		ConfigCleanupPolicy: CleanupPolicyCompact,
	}
	if !reflect.DeepEqual(topic.Config, wantCfg) {
		t.Errorf("restored config = %v, want %v", topic.Config, wantCfg)
	}
	if topic.ReplicationFactor != 2 {
		t.Errorf("restored replication factor = %d, want 2", topic.ReplicationFactor)
	}

	p, ok := restored.GetPartition("events", 0)
	if !ok {
		t.Fatal("partition events/0 missing after restore")
	}
	if p.LeaderEpoch != 7 {
		t.Errorf("restored leader epoch = %d, want 7", p.LeaderEpoch)
	}
	if !reflect.DeepEqual(p.ISR, []string{"b1", "b2"}) {
		t.Errorf("restored ISR = %v, want [b1 b2]", p.ISR)
	}
	if p.Leader != "b1" {
		t.Errorf("restored leader = %q, want b1", p.Leader)
	}
}

func TestCoordinatorPartition(t *testing.T) {
	// Fixed expected values: FNV-1a 32-bit of the group ID mod 8. These pin
	// the group -> coordinator partition mapping; if this test fails, the
	// hash function changed and existing offset data would be orphaned.
	fixed := []struct {
		groupID string
		want    int32
	}{
		{"", 5},                  // fnv32a("") = 2166136261
		{"group-a", 6},           // fnv32a = 1036497238
		{"group-b", 3},           // fnv32a = 1019719619
		{"my-consumer-group", 4}, // fnv32a = 1521237956
		{"order-processors", 3},  // fnv32a = 3598792195 (exercises uint32 > MaxInt32)
	}
	for _, tc := range fixed {
		if got := CoordinatorPartition(tc.groupID, DefaultOffsetsTopicPartitions); got != tc.want {
			t.Errorf("CoordinatorPartition(%q, 8) = %d, want %d", tc.groupID, got, tc.want)
		}
	}

	// Bounds: result is always in [0, numPartitions).
	groups := []string{"a", "b", "c", "group-1", "group-2", "x/y/z", "日本語"}
	for _, n := range []int32{1, 2, 3, 8, 50} {
		for _, g := range groups {
			got := CoordinatorPartition(g, n)
			if got < 0 || got >= n {
				t.Errorf("CoordinatorPartition(%q, %d) = %d, out of range", g, n, got)
			}
		}
	}

	// numPartitions == 1 always maps to 0.
	if got := CoordinatorPartition("anything", 1); got != 0 {
		t.Errorf("CoordinatorPartition(_, 1) = %d, want 0", got)
	}

	// Guard: non-positive partition counts return 0.
	if got := CoordinatorPartition("g", 0); got != 0 {
		t.Errorf("CoordinatorPartition(g, 0) = %d, want 0", got)
	}
	if got := CoordinatorPartition("g", -3); got != 0 {
		t.Errorf("CoordinatorPartition(g, -3) = %d, want 0", got)
	}

	// Determinism.
	if CoordinatorPartition("stable", 8) != CoordinatorPartition("stable", 8) {
		t.Error("CoordinatorPartition is not deterministic")
	}
}

func TestOffsetsTopicConstants(t *testing.T) {
	if OffsetsTopicName != "__gofka_offsets" {
		t.Errorf("OffsetsTopicName = %q, want __gofka_offsets", OffsetsTopicName)
	}
	if DefaultOffsetsTopicPartitions != 8 {
		t.Errorf("DefaultOffsetsTopicPartitions = %d, want 8", DefaultOffsetsTopicPartitions)
	}
}
