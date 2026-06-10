package broker

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/prashanth8983/gofka/pkg/metadata"
)

func TestDeleteTopicRemovesMetadataAndLogs(t *testing.T) {
	b := newTestBroker(t, "del-broker", 9650)

	if err := b.CreateTopic("doomed", 2); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if _, err := b.ProduceMessageToPartition("doomed", 0, []byte("m0")); err != nil {
		t.Fatalf("produce: %v", err)
	}
	if _, err := b.ProduceMessageToPartition("doomed", 1, []byte("m1")); err != nil {
		t.Fatalf("produce: %v", err)
	}

	topicDir := filepath.Join(b.logDir, "doomed")
	if _, err := os.Stat(topicDir); err != nil {
		t.Fatalf("expected topic dir %s to exist: %v", topicDir, err)
	}

	if err := b.DeleteTopic("doomed"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}

	if _, exists := b.metadataStore.GetTopic("doomed"); exists {
		t.Error("topic still present in metadata after delete")
	}
	if _, exists := b.metadataStore.GetPartition("doomed", 0); exists {
		t.Error("partition metadata still present after delete")
	}

	b.mu.RLock()
	_, log0 := b.logs[logKey("doomed", 0)]
	_, log1 := b.logs[logKey("doomed", 1)]
	b.mu.RUnlock()
	if log0 || log1 {
		t.Error("partition logs still in the in-memory map after delete")
	}

	if _, err := os.Stat(topicDir); !os.IsNotExist(err) {
		t.Errorf("topic dir %s still on disk after delete (err=%v)", topicDir, err)
	}

	// Idempotent: deleting a non-existent topic is a no-op.
	if err := b.DeleteTopic("doomed"); err != nil {
		t.Errorf("second DeleteTopic should be a no-op, got: %v", err)
	}
	if err := b.DeleteTopic("never-existed"); err != nil {
		t.Errorf("deleting unknown topic should be a no-op, got: %v", err)
	}
}

func TestDeleteTopicRefusesInternalOffsetsTopic(t *testing.T) {
	b := newTestBroker(t, "del-internal-broker", 9651)

	err := b.DeleteTopic(metadata.OffsetsTopicName)
	if err == nil {
		t.Fatal("deleting the internal offsets topic must be refused")
	}
	if !strings.Contains(err.Error(), "internal") {
		t.Errorf("error should mention the topic is internal, got: %v", err)
	}

	if err := b.DeleteTopic(""); err == nil {
		t.Error("deleting an empty topic name must be refused")
	}
}

func TestReassignPartitionValidation(t *testing.T) {
	b := newTestBroker(t, "reassign-val-broker", 9652)

	if err := b.CreateTopic("orders", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Unknown topic.
	if err := b.ReassignPartition("nope", 0, []string{b.nodeID}); err == nil {
		t.Error("reassigning an unknown topic must fail")
	}

	// Unknown partition.
	if err := b.ReassignPartition("orders", 42, []string{b.nodeID}); err == nil {
		t.Error("reassigning an unknown partition must fail")
	}

	// Empty replica set.
	if err := b.ReassignPartition("orders", 0, nil); err == nil {
		t.Error("empty replica set must fail")
	}

	// Duplicate replicas.
	if err := b.ReassignPartition("orders", 0, []string{b.nodeID, b.nodeID}); err == nil {
		t.Error("duplicate replicas must fail")
	}

	// Unknown broker.
	if err := b.ReassignPartition("orders", 0, []string{"ghost-broker"}); err == nil {
		t.Error("reassigning to an unregistered broker must fail")
	}
}

func TestReassignPartitionLeaderChangeBumpsEpoch(t *testing.T) {
	b := newTestBroker(t, "reassign-move-broker", 9653)

	if err := b.CreateTopic("payments", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	// Register a second (fictional) broker so it passes validation.
	b.metadataStore.AddBroker(&metadata.Broker{ID: "b2", Addr: "127.0.0.1:19992"})

	before, ok := b.metadataStore.GetPartition("payments", 0)
	if !ok {
		t.Fatal("partition payments-0 missing")
	}
	if before.Leader != b.nodeID {
		t.Fatalf("precondition: leader=%s, want %s", before.Leader, b.nodeID)
	}

	// Move the partition entirely to b2: the old leader is no longer a
	// member, so leadership moves to newReplicas[0] with a bumped epoch.
	if err := b.ReassignPartition("payments", 0, []string{"b2"}); err != nil {
		t.Fatalf("ReassignPartition: %v", err)
	}

	after, ok := b.metadataStore.GetPartition("payments", 0)
	if !ok {
		t.Fatal("partition payments-0 missing after reassignment")
	}
	if after.Leader != "b2" {
		t.Errorf("leader=%s, want b2", after.Leader)
	}
	if after.LeaderEpoch != before.LeaderEpoch+1 {
		t.Errorf("leader epoch=%d, want %d (bumped on leader change)",
			after.LeaderEpoch, before.LeaderEpoch+1)
	}
	if !reflect.DeepEqual(after.Replicas, []string{"b2"}) {
		t.Errorf("replicas=%v, want [b2]", after.Replicas)
	}
	// Old ISR ∩ {b2} is empty, so the ISR must be exactly the new leader.
	if !reflect.DeepEqual(after.ISR, []string{"b2"}) {
		t.Errorf("ISR=%v, want [b2]", after.ISR)
	}
}

func TestReassignPartitionKeepingLeaderDoesNotBumpEpoch(t *testing.T) {
	b := newTestBroker(t, "reassign-keep-broker", 9654)

	if err := b.CreateTopic("invoices", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	b.metadataStore.AddBroker(&metadata.Broker{ID: "b2", Addr: "127.0.0.1:19993"})

	before, ok := b.metadataStore.GetPartition("invoices", 0)
	if !ok {
		t.Fatal("partition invoices-0 missing")
	}

	// Expand the replica set while keeping the current leader a member.
	if err := b.ReassignPartition("invoices", 0, []string{before.Leader, "b2"}); err != nil {
		t.Fatalf("ReassignPartition: %v", err)
	}

	after, ok := b.metadataStore.GetPartition("invoices", 0)
	if !ok {
		t.Fatal("partition invoices-0 missing after reassignment")
	}
	if after.Leader != before.Leader {
		t.Errorf("leader=%s, want unchanged %s", after.Leader, before.Leader)
	}
	if after.LeaderEpoch != before.LeaderEpoch {
		t.Errorf("leader epoch=%d, want unchanged %d", after.LeaderEpoch, before.LeaderEpoch)
	}
	if !reflect.DeepEqual(after.Replicas, []string{before.Leader, "b2"}) {
		t.Errorf("replicas=%v, want [%s b2]", after.Replicas, before.Leader)
	}
	// The surviving leader stays in the ISR; b2 joins the ISR only once it
	// catches up, so right after reassignment the ISR is just the leader.
	if !reflect.DeepEqual(after.ISR, []string{before.Leader}) {
		t.Errorf("ISR=%v, want [%s]", after.ISR, before.Leader)
	}
}
