package broker

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	logpkg "github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// Ports for these tests live in the 9450+ range (raft = +10000, gRPC = +1000,
// metrics = +2000) to avoid clashing with broker_test.go (909x) and
// replication_test.go (930x).

func coordDirs(port int) (logDir, raftDir string) {
	return "/tmp/gofka/test-logs-" + itoa(port), "/tmp/gofka/test-raft-" + itoa(port)
}

// startCoordBroker builds and starts a standalone broker on the given port,
// waiting for Raft leadership. When clean is false the existing log/raft
// directories are reused (restart scenario).
func startCoordBroker(t *testing.T, name string, port int, clean bool) *Broker {
	t.Helper()
	logDir, raftDir := coordDirs(port)
	if clean {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	}

	b, err := NewBroker(name, ":"+itoa(port), logDir, "127.0.0.1:"+itoa(port+10000), raftDir)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	if err := b.Start(true, []string{"127.0.0.1:" + itoa(port+10000)}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if b.consensus.IsLeader() {
			return b
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("broker did not become Raft leader")
	return nil
}

// waitForOffsetsTopic polls until the controller has provisioned the internal
// offsets topic with the compact cleanup policy.
func waitForOffsetsTopic(t *testing.T, b *Broker) *metadata.Topic {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if topic, ok := b.metadataStore.GetTopic(metadata.OffsetsTopicName); ok {
			if topic.ConfigString(metadata.ConfigCleanupPolicy, "") == metadata.CleanupPolicyCompact {
				return topic
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("offsets topic was not provisioned with compact cleanup policy")
	return nil
}

func TestOffsetsTopicProvisionAndRoundTrip(t *testing.T) {
	port := 9450
	logDir, raftDir := coordDirs(port)
	defer os.RemoveAll(logDir)
	defer os.RemoveAll(raftDir)

	b := startCoordBroker(t, "coord-broker-a", port, true)
	defer b.Stop()

	topic := waitForOffsetsTopic(t, b)
	if topic.NumPartitions != metadata.DefaultOffsetsTopicPartitions {
		t.Errorf("offsets topic partitions=%d, want %d", topic.NumPartitions, metadata.DefaultOffsetsTopicPartitions)
	}

	// Single-broker cluster: this broker coordinates every group.
	id, addr, err := b.FindCoordinator("group-1")
	if err != nil {
		t.Fatalf("FindCoordinator: %v", err)
	}
	if id != b.nodeID || addr != b.addr {
		t.Errorf("FindCoordinator=(%s,%s), want (%s,%s)", id, addr, b.nodeID, b.addr)
	}
	if !b.isCoordinatorFor("group-1") {
		t.Error("isCoordinatorFor should be true on a single broker")
	}

	// Commit then fetch must round-trip through the replicated path.
	if err := b.offsetManager.CommitOffset("group-1", "orders", 0, 42, "meta"); err != nil {
		t.Fatalf("CommitOffset: %v", err)
	}
	got, err := b.offsetManager.FetchOffset("group-1", "orders", 0)
	if err != nil {
		t.Fatalf("FetchOffset: %v", err)
	}
	if got != 42 {
		t.Errorf("FetchOffset=%d, want 42", got)
	}

	// The commit must exist as a keyed record in the group's offsets partition.
	p := metadata.CoordinatorPartition("group-1", topic.NumPartitions)
	plog := b.getLog(metadata.OffsetsTopicName, p)
	if plog == nil {
		t.Fatalf("no log for offsets partition %d", p)
	}
	if plog.GetLogEndOffset() == plog.GetBaseOffset() {
		t.Fatal("offsets partition log is empty after commit")
	}
	envelopes, _, err := plog.ReadBatch(plog.GetBaseOffset(), 1<<20)
	if err != nil || len(envelopes) == 0 {
		t.Fatalf("ReadBatch on offsets partition: n=%d err=%v", len(envelopes), err)
	}
	_, key, value, err := logpkg.DecodeRecord(envelopes[len(envelopes)-1])
	if err != nil {
		t.Fatalf("DecodeRecord: %v", err)
	}
	wantKey := "group-1\x00orders\x000"
	if string(key) != wantKey {
		t.Errorf("offset record key=%q, want %q", key, wantKey)
	}
	if len(value) == 0 {
		t.Error("offset record value is empty, want JSON commit payload")
	}
}

func TestOffsetDurabilityAcrossRestart(t *testing.T) {
	port := 9452
	logDir, raftDir := coordDirs(port)
	defer os.RemoveAll(logDir)
	defer os.RemoveAll(raftDir)

	b1 := startCoordBroker(t, "coord-broker-b", port, true)
	waitForOffsetsTopic(t, b1)

	if err := b1.offsetManager.CommitOffset("durable-g", "events", 2, 7, ""); err != nil {
		b1.Stop()
		t.Fatalf("CommitOffset: %v", err)
	}
	if got, err := b1.offsetManager.FetchOffset("durable-g", "events", 2); err != nil || got != 7 {
		b1.Stop()
		t.Fatalf("pre-restart FetchOffset=(%d,%v), want (7,nil)", got, err)
	}

	if err := b1.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// Remove the legacy JSON offset store to prove recovery comes from the
	// replicated offsets partition, not the files.
	if err := os.RemoveAll(filepath.Join(logDir, "offsets")); err != nil {
		t.Fatalf("failed to remove legacy offsets dir: %v", err)
	}

	time.Sleep(500 * time.Millisecond) // let ports drain

	b2 := startCoordBroker(t, "coord-broker-b", port, false)
	defer b2.Stop()

	// After leadership + offsets-topic provisioning, the coordinator must
	// replay the offsets partition and serve the committed value.
	deadline := time.Now().Add(20 * time.Second)
	var got int64
	var err error
	for time.Now().Before(deadline) {
		got, err = b2.offsetManager.FetchOffset("durable-g", "events", 2)
		if err == nil && got == 7 {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("post-restart FetchOffset=(%d,%v), want (7,nil)", got, err)
}

func TestOffsetTombstoneAfterCacheReload(t *testing.T) {
	port := 9454
	logDir, raftDir := coordDirs(port)
	defer os.RemoveAll(logDir)
	defer os.RemoveAll(raftDir)

	b := startCoordBroker(t, "coord-broker-c", port, true)
	defer b.Stop()

	waitForOffsetsTopic(t, b)

	om := b.offsetManager
	if err := om.CommitOffset("tomb-g", "t1", 0, 5, ""); err != nil {
		t.Fatalf("CommitOffset: %v", err)
	}
	if got, err := om.FetchOffset("tomb-g", "t1", 0); err != nil || got != 5 {
		t.Fatalf("FetchOffset=(%d,%v), want (5,nil)", got, err)
	}

	if err := om.DeleteTopicOffsets("tomb-g", "t1"); err != nil {
		t.Fatalf("DeleteTopicOffsets: %v", err)
	}

	// Drop the in-memory cache and force a replay of the offsets partition:
	// the tombstone must win over the earlier commit.
	om.mu.Lock()
	om.offsets = make(map[string]map[string]map[int32]*OffsetMetadata)
	om.loadedPartitions = make(map[int32]bool)
	om.mu.Unlock()

	got, err := om.FetchOffset("tomb-g", "t1", 0)
	if err == nil {
		t.Fatalf("FetchOffset after tombstone returned %d, want error", got)
	}
	if got != -1 {
		t.Errorf("FetchOffset after tombstone offset=%d, want -1", got)
	}
}
