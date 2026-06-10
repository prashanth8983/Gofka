package broker

import (
	"os"
	"strings"
	"testing"
	"time"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// newTestBroker spins up a standalone broker on the given ports and waits
// for Raft leadership so the produce path is fully operational.
func newTestBroker(t *testing.T, name string, port int) *Broker {
	t.Helper()
	addr := ":" + itoa(port)
	logDir := "/tmp/gofka/test-logs-" + itoa(port)
	raftAddr := "127.0.0.1:" + itoa(port+10000)
	raftDir := "/tmp/gofka/test-raft-" + itoa(port)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)
	t.Cleanup(func() {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	})

	b, err := NewBroker(name, addr, logDir, raftAddr, raftDir)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	if err := b.Start(true, []string{raftAddr}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { b.Stop() })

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

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits []byte
	for n > 0 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
		n /= 10
	}
	return string(digits)
}

func TestProduceAcksAllSingleReplica(t *testing.T) {
	b := newTestBroker(t, "acks-all-broker", 9301)

	// acks=-1 on a single-replica partition must succeed: the leader IS the
	// full ISR, so the HW advances to the LEO on append.
	offset, err := b.ProduceMessageWithAcksToPartition("orders", 0, []byte("m0"), -1, 2000)
	if err != nil {
		t.Fatalf("acks=all produce failed: %v", err)
	}
	if offset != 0 {
		t.Errorf("offset=%d, want 0", offset)
	}

	hw := b.replicationManager.GetHighWatermark("orders", 0)
	if hw != 1 {
		t.Errorf("high watermark=%d, want 1", hw)
	}
}

func TestIdempotentProduceDedup(t *testing.T) {
	b := newTestBroker(t, "idem-broker", 9302)

	off1, err := b.ProduceIdempotent("idem", 0, []byte("v"), 1, 1000, "pid-1", 0)
	if err != nil {
		t.Fatalf("first produce: %v", err)
	}

	// Retry of the same sequence must return the original offset without
	// appending again.
	off2, err := b.ProduceIdempotent("idem", 0, []byte("v"), 1, 1000, "pid-1", 0)
	if err != nil {
		t.Fatalf("duplicate produce: %v", err)
	}
	if off1 != off2 {
		t.Errorf("duplicate returned offset %d, want %d", off2, off1)
	}

	log := b.getLog("idem", 0)
	if leo := log.GetLogEndOffset(); leo != 1 {
		t.Errorf("LEO=%d after duplicate, want 1 (no double append)", leo)
	}

	// A sequence gap must be rejected, not silently appended.
	if _, err := b.ProduceIdempotent("idem", 0, []byte("v2"), 1, 1000, "pid-1", 5); err == nil {
		t.Error("out-of-order sequence should be rejected")
	}

	// The next contiguous sequence is accepted.
	if _, err := b.ProduceIdempotent("idem", 0, []byte("v1"), 1, 1000, "pid-1", 1); err != nil {
		t.Errorf("next sequence rejected: %v", err)
	}
}

func TestConsumeCappedAtHighWatermark(t *testing.T) {
	b := newTestBroker(t, "hw-broker", 9303)

	for i := 0; i < 5; i++ {
		if _, err := b.ProduceMessage("capped", []byte("m")); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}

	msgs, hw, err := b.ConsumeBatch("capped", 0, 0, 1<<20)
	if err != nil {
		t.Fatalf("ConsumeBatch: %v", err)
	}
	if hw != 5 {
		t.Errorf("hw=%d, want 5", hw)
	}
	if len(msgs) != 5 {
		t.Errorf("got %d messages, want 5", len(msgs))
	}

	// Reading at the HW returns an empty batch, not an error.
	msgs, _, err = b.ConsumeBatch("capped", 0, 5, 1<<20)
	if err != nil || len(msgs) != 0 {
		t.Errorf("read at HW: msgs=%d err=%v, want empty/nil", len(msgs), err)
	}
}

func TestReplicaFetchEpochFencing(t *testing.T) {
	b := newTestBroker(t, "fence-broker", 9304)

	if _, err := b.ProduceMessage("fenced", []byte("m")); err != nil {
		t.Fatalf("produce: %v", err)
	}
	// Force the replication manager to pick up leadership state.
	b.replicationManager.Reconcile()

	// A fetch carrying a stale epoch must be fenced.
	resp := b.replicationManager.HandleReplicaFetch(&gofkav1.ReplicaFetchRequest{
		Topic:       "fenced",
		Partition:   0,
		FetchOffset: 0,
		ReplicaId:   "other-broker",
		LeaderEpoch: 99,
	})
	if resp.Error != errFencedEpoch {
		t.Errorf("stale epoch fetch error=%q, want %q", resp.Error, errFencedEpoch)
	}
}

func TestFollowerFetchAdvancesHighWatermark(t *testing.T) {
	b := newTestBroker(t, "follower-broker", 9305)

	// Manufacture a two-replica partition led by this broker.
	b.metadataStore.AddTopic(&metadata.Topic{Name: "repl", NumPartitions: 1, ReplicationFactor: 2})
	b.metadataStore.AddPartition(&metadata.Partition{
		TopicName:   "repl",
		ID:          0,
		Leader:      b.nodeID,
		Replicas:    []string{b.nodeID, "follower-1"},
		LeaderEpoch: 3,
		ISR:         []string{b.nodeID, "follower-1"},
	})
	if _, err := b.getOrCreateLogForPartition("repl", 0); err != nil {
		t.Fatal(err)
	}
	b.replicationManager.Reconcile()

	log := b.getLog("repl", 0)
	for i := 0; i < 3; i++ {
		if _, err := log.Append([]byte("m")); err != nil {
			t.Fatal(err)
		}
	}
	b.replicationManager.OnLeaderAppend("repl", 0)

	// Before the follower fetches anything, nothing past the initial HW is
	// committed (the follower's progress is unknown).
	fetch := func(offset int64) *gofkav1.ReplicaFetchResponse {
		return b.replicationManager.HandleReplicaFetch(&gofkav1.ReplicaFetchRequest{
			Topic:       "repl",
			Partition:   0,
			FetchOffset: offset,
			MaxBytes:    1 << 20,
			ReplicaId:   "follower-1",
			LeaderEpoch: 3,
		})
	}

	// Follower starts at 0: gets records, HW must NOT cover unreplicated data.
	resp := fetch(0)
	if resp.Error != "" {
		t.Fatalf("fetch error: %v", resp.Error)
	}
	if len(resp.Records) != 3 {
		t.Fatalf("got %d records, want 3", len(resp.Records))
	}
	if resp.HighWatermark > 0 {
		t.Errorf("hw=%d before follower caught up, want 0", resp.HighWatermark)
	}

	// Follower confirms it has all 3 records by fetching at offset 3.
	resp = fetch(3)
	if resp.HighWatermark != 3 {
		t.Errorf("hw=%d after follower caught up, want 3", resp.HighWatermark)
	}

	// ISR should now include the follower.
	isr := b.replicationManager.GetISR("repl", 0)
	if len(isr) != 2 {
		t.Errorf("ISR=%v, want both replicas", isr)
	}

	// And an acks=all produce should now complete (the follower is in sync;
	// since WaitForOffset needs another fetch to confirm, run it in the
	// background).
	done := make(chan error, 1)
	var offset int64
	go func() {
		var err error
		offset, err = b.ProduceMessageWithAcksToPartition("repl", 0, []byte("m3"), -1, 5000)
		done <- err
	}()

	// Simulate the follower replicating the new record.
	deadline := time.Now().Add(3 * time.Second)
	for {
		resp := fetch(4)
		if resp.HighWatermark >= 4 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("acks=all produce with follower: %v", err)
		}
		if offset != 3 {
			t.Errorf("offset=%d, want 3", offset)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("acks=all produce did not complete")
	}
}

func TestProducerStateExpiry(t *testing.T) {
	m := newProducerStateManager()
	m.record("pid", "t", 0, 0, 0)
	dup, _, err := m.check("pid", "t", 0, 0)
	if err != nil || !dup {
		t.Errorf("expected duplicate, got dup=%v err=%v", dup, err)
	}

	m.expiry = 0
	m.expireIdle()
	dup, _, err = m.check("pid", "t", 0, 99)
	if err != nil || dup {
		t.Errorf("expired producer should be treated as new, got dup=%v err=%v", dup, err)
	}
}

func TestNotLeaderProduceRejected(t *testing.T) {
	b := newTestBroker(t, "notleader-broker", 9306)

	b.metadataStore.AddTopic(&metadata.Topic{Name: "foreign", NumPartitions: 1, ReplicationFactor: 1})
	b.metadataStore.AddPartition(&metadata.Partition{
		TopicName: "foreign",
		ID:        0,
		Leader:    "some-other-broker",
		Replicas:  []string{"some-other-broker"},
		ISR:       []string{"some-other-broker"},
	})

	_, err := b.ProduceMessageWithAcksToPartition("foreign", 0, []byte("m"), 1, 1000)
	if err == nil || !strings.Contains(err.Error(), "not leader") {
		t.Errorf("produce to foreign partition: err=%v, want not-leader error", err)
	}
}
