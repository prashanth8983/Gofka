package broker

import (
	"os"
	"testing"

	"github.com/prashanth8983/gofka/pkg/metadata"
)

// newUnstartedBroker builds a broker without starting any background loops,
// so tests can drive replication reconciliation and offset-cache state
// deterministically.
func newUnstartedBroker(t *testing.T, name string, port int) *Broker {
	t.Helper()
	logDir := "/tmp/gofka/test-logs-" + itoa(port)
	raftDir := "/tmp/gofka/test-raft-" + itoa(port)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)
	t.Cleanup(func() {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	})

	b, err := NewBroker(name, ":"+itoa(port), logDir, "127.0.0.1:"+itoa(port+10000), raftDir)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	return b
}

// setOffsetsPartitionLeader rewrites the leader of one offsets-topic
// partition in cluster metadata and reconciles replication state, simulating
// a leadership change as observed via Raft metadata.
func setOffsetsPartitionLeader(b *Broker, p int32, leader string) {
	b.metadataStore.UpdatePartition(&metadata.Partition{
		TopicName: metadata.OffsetsTopicName,
		ID:        p,
		Leader:    leader,
		Replicas:  []string{leader},
		ISR:       []string{leader},
	})
	b.replicationManager.Reconcile()
}

// TestOffsetCacheInvalidatedOnDemotion exercises the demote → re-promote
// sequence on an offsets-topic coordinator:
//
//  1. load an offsets partition into the cache while leading it,
//  2. lose leadership (records may now be replicated past this broker's
//     stale cache),
//  3. invalidate — the loaded flag and all cached offsets for groups
//     coordinated through that partition must be dropped,
//  4. regain leadership — the next access replays the log instead of
//     serving the stale cache.
func TestOffsetCacheInvalidatedOnDemotion(t *testing.T) {
	const numPartitions = 4
	b := newUnstartedBroker(t, "offsets-inval-broker", 9381)

	// Provision the offsets topic with this broker leading every partition.
	b.metadataStore.AddTopic(&metadata.Topic{
		Name:              metadata.OffsetsTopicName,
		NumPartitions:     numPartitions,
		ReplicationFactor: 1,
	})
	for p := int32(0); p < numPartitions; p++ {
		b.metadataStore.AddPartition(&metadata.Partition{
			TopicName: metadata.OffsetsTopicName,
			ID:        p,
			Leader:    b.nodeID,
			Replicas:  []string{b.nodeID},
			ISR:       []string{b.nodeID},
		})
	}
	b.replicationManager.Reconcile()

	groupID := "inval-test-group"
	p := metadata.CoordinatorPartition(groupID, numPartitions)

	om := b.offsetManager
	if err := om.ensureOffsetsPartitionLoaded(p); err != nil {
		t.Fatalf("ensureOffsetsPartitionLoaded: %v", err)
	}
	om.mu.RLock()
	loaded := om.loadedPartitions[p]
	om.mu.RUnlock()
	if !loaded {
		t.Fatalf("partition %d not marked loaded after replay", p)
	}

	// Seed a cached offset for the group, as if served while leading.
	om.mu.Lock()
	om.setOffsetLocked(groupID, "orders", 0, &OffsetMetadata{Offset: 42})
	om.mu.Unlock()

	// While still leader, invalidation must be a no-op.
	om.invalidateUnledOffsetPartitions()
	om.mu.RLock()
	loaded = om.loadedPartitions[p]
	om.mu.RUnlock()
	if !loaded {
		t.Fatal("invalidation dropped a partition this broker still leads")
	}

	// Demote: another broker now leads the group's offsets partition.
	setOffsetsPartitionLeader(b, p, "other-broker")
	if b.replicationManager.IsLeader(metadata.OffsetsTopicName, p) {
		t.Fatal("test setup: broker still leads partition after demotion")
	}

	om.invalidateUnledOffsetPartitions()

	om.mu.RLock()
	loaded = om.loadedPartitions[p]
	_, groupCached := om.offsets[groupID]
	om.mu.RUnlock()
	if loaded {
		t.Errorf("loadedPartitions[%d] still true after losing leadership", p)
	}
	if groupCached {
		t.Errorf("cached offsets for group %q survived invalidation", groupID)
	}

	// Re-promote and access again: the partition must be replayed from the
	// log. The log holds no commits, so the stale in-memory offset (42) must
	// NOT reappear.
	setOffsetsPartitionLeader(b, p, b.nodeID)
	if err := om.ensureOffsetsPartitionLoaded(p); err != nil {
		t.Fatalf("ensureOffsetsPartitionLoaded after re-promotion: %v", err)
	}
	om.mu.RLock()
	loaded = om.loadedPartitions[p]
	_, groupCached = om.offsets[groupID]
	om.mu.RUnlock()
	if !loaded {
		t.Errorf("partition %d not reloaded after re-promotion", p)
	}
	if groupCached {
		t.Errorf("stale offsets for group %q resurfaced after re-promotion", groupID)
	}
}

// TestEnsureLoadedInvalidatesFirst verifies that the lazy path itself —
// ensureOffsetsPartitionLoaded — performs the invalidation pass, so a
// re-promoted coordinator cannot serve its stale cache even if the periodic
// loop has not fired yet.
func TestEnsureLoadedInvalidatesFirst(t *testing.T) {
	const numPartitions = 2
	b := newUnstartedBroker(t, "offsets-inval-broker2", 9382)

	b.metadataStore.AddTopic(&metadata.Topic{
		Name:              metadata.OffsetsTopicName,
		NumPartitions:     numPartitions,
		ReplicationFactor: 1,
	})
	for p := int32(0); p < numPartitions; p++ {
		b.metadataStore.AddPartition(&metadata.Partition{
			TopicName: metadata.OffsetsTopicName,
			ID:        p,
			Leader:    b.nodeID,
			Replicas:  []string{b.nodeID},
			ISR:       []string{b.nodeID},
		})
	}
	b.replicationManager.Reconcile()

	groupID := "lazy-inval-group"
	p := metadata.CoordinatorPartition(groupID, numPartitions)

	om := b.offsetManager
	if err := om.ensureOffsetsPartitionLoaded(p); err != nil {
		t.Fatalf("ensureOffsetsPartitionLoaded: %v", err)
	}
	om.mu.Lock()
	om.setOffsetLocked(groupID, "orders", 0, &OffsetMetadata{Offset: 7})
	om.mu.Unlock()

	// Demote, then immediately hit the lazy path (no explicit invalidation
	// call): the stale cache must be purged as a side effect.
	setOffsetsPartitionLeader(b, p, "other-broker")
	if err := om.ensureOffsetsPartitionLoaded(p); err != nil {
		t.Fatalf("ensureOffsetsPartitionLoaded after demotion: %v", err)
	}

	om.mu.RLock()
	_, groupCached := om.offsets[groupID]
	om.mu.RUnlock()
	if groupCached {
		t.Errorf("ensureOffsetsPartitionLoaded served stale cache for group %q after demotion", groupID)
	}
}
