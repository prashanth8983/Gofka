package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// Tests are sequential (no t.Parallel anywhere in this package) and each one
// uses its own basePort range: 9800, 9840, 9880, 9920, 9960.

// TestClusterFormation verifies that 3 brokers form one Raft cluster (the
// controller sees 3 voters) and that all 3 register in replicated metadata
// on EVERY broker (heartbeat add_broker path + controller self-registration).
func TestClusterFormation(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	c := StartCluster(t, 3, 9800)

	ci := c.WaitForController(10 * time.Second)
	if got := c.Broker(ci).Consensus().PeerCount(); got != 3 {
		t.Fatalf("controller PeerCount = %d, want 3", got)
	}
	c.WaitForBrokersRegistered(3, 30*time.Second)

	// Sanity: every broker agrees on the same broker set.
	for i := 0; i < 3; i++ {
		ids := map[string]bool{}
		for _, b := range c.Broker(i).GetBrokers() {
			ids[b.ID] = true
		}
		for j := 0; j < 3; j++ {
			if !ids[NodeID(j)] {
				t.Errorf("broker %d does not know %s (knows %v)", i, NodeID(j), ids)
			}
		}
	}
}

// TestReplicatedProduceConsume creates an RF=3 topic, produces 20 records
// with acks=-1 to the leader, waits for every replica to hold LEO=HW=20, and
// consumes all 20 from a follower.
func TestReplicatedProduceConsume(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	c := StartCluster(t, 3, 9840)
	c.WaitForController(10 * time.Second)
	c.WaitForBrokersRegistered(3, 30*time.Second)

	const topic = "events"
	c.CreateTopic(topic, 1, 3, 20*time.Second)
	leaderIdx := c.WaitForPartitionLeader(topic, 0, 20*time.Second)
	c.WaitForISRSize(topic, 0, 3, 20*time.Second)

	values := make([]string, 20)
	for i := range values {
		values[i] = fmt.Sprintf("m-%d", i)
	}
	c.ProduceAcksAll(leaderIdx, topic, 0, values, 30*time.Second)

	for i := 0; i < 3; i++ {
		c.WaitForLEO(i, topic, 0, 20, 20*time.Second)
		c.WaitForHW(i, topic, 0, 20, 20*time.Second)
	}

	followerIdx := (leaderIdx + 1) % 3
	msgs, hw, err := c.Broker(followerIdx).ConsumeBatch(topic, 0, 0, 1<<20)
	if err != nil {
		t.Fatalf("ConsumeBatch on follower %d: %v", followerIdx, err)
	}
	if hw < 20 {
		t.Fatalf("follower HW = %d, want >= 20", hw)
	}
	if len(msgs) != 20 {
		t.Fatalf("consumed %d messages from follower, want 20", len(msgs))
	}
	for i, m := range msgs {
		if string(m) != values[i] {
			t.Errorf("message %d = %q, want %q", i, m, values[i])
		}
	}
}

// TestLeaderFailover kills the partition leader (which is also the
// controller, exercising Raft leadership transfer + controller liveness
// re-seeding), waits for a clean failover with a bumped epoch, produces more
// records on the new leader, and verifies that all acks=-1 records survived
// with no loss and no duplication.
func TestLeaderFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	c := StartCluster(t, 3, 9880)
	c.WaitForController(10 * time.Second)
	c.WaitForBrokersRegistered(3, 30*time.Second)

	const topic = "fo"
	c.CreateTopic(topic, 1, 3, 20*time.Second)
	leaderIdx := c.WaitForPartitionLeader(topic, 0, 20*time.Second)
	c.WaitForISRSize(topic, 0, 3, 20*time.Second)

	first := make([]string, 10)
	for i := range first {
		first[i] = fmt.Sprintf("a-%d", i)
	}
	c.ProduceAcksAll(leaderIdx, topic, 0, first, 30*time.Second)

	meta, ok := c.PartitionMeta(topic, 0)
	if !ok {
		t.Fatal("partition metadata missing")
	}
	oldEpoch := meta.LeaderEpoch

	c.StopBroker(leaderIdx)

	// Controller failover (if the leader was the controller) + broker
	// session expiry (9s) + election: allow up to 30s.
	newLeaderIdx := c.WaitForNewPartitionLeader(topic, 0, oldEpoch, 30*time.Second)
	if newLeaderIdx == leaderIdx {
		t.Fatalf("new leader is the stopped broker %d", leaderIdx)
	}
	newMeta, _ := c.PartitionMeta(topic, 0)
	if newMeta.LeaderEpoch <= oldEpoch {
		t.Fatalf("leader epoch = %d, want > %d", newMeta.LeaderEpoch, oldEpoch)
	}

	second := make([]string, 10)
	for i := range second {
		second[i] = fmt.Sprintf("b-%d", i)
	}
	// ISR has shrunk to 2 — fine, min.insync.replicas is 1.
	c.ProduceAcksAll(newLeaderIdx, topic, 0, second, 30*time.Second)

	c.WaitForHW(newLeaderIdx, topic, 0, 20, 20*time.Second)
	msgs, _, err := c.Broker(newLeaderIdx).ConsumeBatch(topic, 0, 0, 1<<20)
	if err != nil {
		t.Fatalf("ConsumeBatch on new leader: %v", err)
	}
	if len(msgs) != 20 {
		t.Fatalf("consumed %d messages after failover, want exactly 20 (no loss, no duplicates)", len(msgs))
	}
	seen := map[string]int{}
	for _, m := range msgs {
		seen[string(m)]++
	}
	for _, want := range append(append([]string{}, first...), second...) {
		switch seen[want] {
		case 1:
			// ok
		case 0:
			t.Errorf("acks=-1 record %q lost across failover", want)
		default:
			t.Errorf("record %q duplicated %d times", want, seen[want])
		}
	}
}

// TestOffsetsSurviveCoordinatorFailover commits a group offset through a
// non-coordinator broker (proving coordinator proxying), kills the
// coordinator, and verifies the offset is recovered from the replicated
// offsets topic by the new coordinator (replay path).
func TestOffsetsSurviveCoordinatorFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	c := StartCluster(t, 3, 9920)
	c.WaitForController(10 * time.Second)
	c.WaitForBrokersRegistered(3, 30*time.Second)

	// Wait for the internal offsets topic to be provisioned with RF=3
	// (provisioning is delayed until the cluster has fully formed).
	c.waitUntil(45*time.Second, "offsets topic provisioned with RF=3", func() bool {
		ps := c.Broker(0).GetPartitions(metadata.OffsetsTopicName)
		if int32(len(ps)) != metadata.DefaultOffsetsTopicPartitions {
			return false
		}
		for _, p := range ps {
			if p.Leader == "" || len(p.Replicas) != 3 {
				return false
			}
		}
		return true
	})

	// Pick a group whose coordinator is NOT the controller so this test
	// exercises only coordinator/partition failover (controller failover is
	// covered by TestLeaderFailover).
	ctrlIdx, _ := c.ControllerIndex()
	group := ""
	coordIdx := -1
	for i := 1; i <= 64 && group == ""; i++ {
		g := fmt.Sprintf("g%d", i)
		id, _, err := c.Broker(0).FindCoordinator(g)
		if err != nil {
			continue
		}
		if idx := c.IndexOf(id); idx >= 0 && idx != ctrlIdx {
			group, coordIdx = g, idx
		}
	}
	if group == "" {
		t.Fatal("could not find a group whose coordinator is not the controller")
	}
	offsetsPartition := metadata.CoordinatorPartition(group, metadata.DefaultOffsetsTopicPartitions)
	t.Logf("group %s -> offsets partition %d, coordinator broker %d (%s), controller %d",
		group, offsetsPartition, coordIdx, NodeID(coordIdx), ctrlIdx)

	if got := c.WaitForPartitionLeader(metadata.OffsetsTopicName, offsetsPartition, 20*time.Second); got != coordIdx {
		t.Fatalf("offsets partition %d led by broker %d, expected coordinator %d", offsetsPartition, got, coordIdx)
	}
	c.WaitForISRSize(metadata.OffsetsTopicName, offsetsPartition, 3, 20*time.Second)

	// Commit through a NON-coordinator broker: must be proxied to coordIdx.
	committerIdx := (coordIdx + 1) % 3
	om := c.Broker(committerIdx).GetOffsetManager()
	commitDeadline := time.Now().Add(20 * time.Second)
	for {
		err := om.CommitOffset(group, "orders", 0, 42, "")
		if err == nil {
			break
		}
		if time.Now().After(commitDeadline) {
			t.Fatalf("proxied CommitOffset never succeeded: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if got, err := om.FetchOffset(group, "orders", 0); err != nil || got != 42 {
		t.Fatalf("pre-failover FetchOffset = %d, %v; want 42", got, err)
	}

	oldMeta, _ := c.PartitionMeta(metadata.OffsetsTopicName, offsetsPartition)
	c.StopBroker(coordIdx)

	newCoordIdx := c.WaitForNewPartitionLeader(metadata.OffsetsTopicName, offsetsPartition, oldMeta.LeaderEpoch, 30*time.Second)
	t.Logf("offsets partition %d moved to broker %d (%s)", offsetsPartition, newCoordIdx, NodeID(newCoordIdx))

	// Fetch via a surviving broker: routes to the new coordinator, which
	// must rebuild its cache by replaying the replicated offsets partition.
	survivorIdx := -1
	for i := 0; i < 3; i++ {
		if i != coordIdx {
			survivorIdx = i
			break
		}
	}
	fetchDeadline := time.Now().Add(30 * time.Second)
	for {
		got, err := c.Broker(survivorIdx).GetOffsetManager().FetchOffset(group, "orders", 0)
		if err == nil && got == 42 {
			return // success
		}
		if time.Now().After(fetchDeadline) {
			t.Fatalf("post-failover FetchOffset = %d, %v; want 42", got, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestEpochFencingAfterFailover verifies that after a leadership change the
// metadata epoch is bumped and the new leader rejects replica fetches that
// carry the old (stale) leader epoch, while accepting current-epoch fetches.
// The stale fetch is constructed directly (no broker restart involved).
func TestEpochFencingAfterFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("integration test")
	}
	c := StartCluster(t, 3, 9960)
	c.WaitForController(10 * time.Second)
	c.WaitForBrokersRegistered(3, 30*time.Second)

	const topic = "fence"
	c.CreateTopic(topic, 1, 3, 20*time.Second)
	leaderIdx := c.WaitForPartitionLeader(topic, 0, 20*time.Second)
	c.WaitForISRSize(topic, 0, 3, 20*time.Second)

	values := []string{"v-0", "v-1", "v-2", "v-3", "v-4"}
	c.ProduceAcksAll(leaderIdx, topic, 0, values, 30*time.Second)

	meta, _ := c.PartitionMeta(topic, 0)
	oldEpoch := meta.LeaderEpoch

	c.StopBroker(leaderIdx)
	newLeaderIdx := c.WaitForNewPartitionLeader(topic, 0, oldEpoch, 30*time.Second)
	newMeta, _ := c.PartitionMeta(topic, 0)
	if newMeta.LeaderEpoch <= oldEpoch {
		t.Fatalf("leader epoch = %d, want > %d", newMeta.LeaderEpoch, oldEpoch)
	}

	rm := c.Broker(newLeaderIdx).GetReplicationManager()

	// A fetch carrying the stale epoch (as the dead ex-leader would send if
	// it came back as a zombie follower) must be fenced.
	stale := rm.HandleReplicaFetch(&gofkav1.ReplicaFetchRequest{
		Topic:       topic,
		Partition:   0,
		FetchOffset: 0,
		MaxBytes:    1 << 20,
		ReplicaId:   NodeID(leaderIdx),
		LeaderEpoch: oldEpoch,
	})
	if !strings.Contains(stale.Error, "fenced") {
		t.Fatalf("stale-epoch fetch error = %q, want fencing error", stale.Error)
	}
	if len(stale.Records) != 0 {
		t.Fatalf("stale-epoch fetch returned %d records, want 0", len(stale.Records))
	}

	// The same fetch at the current epoch is served.
	fresh := rm.HandleReplicaFetch(&gofkav1.ReplicaFetchRequest{
		Topic:       topic,
		Partition:   0,
		FetchOffset: 0,
		MaxBytes:    1 << 20,
		ReplicaId:   NodeID(leaderIdx),
		LeaderEpoch: newMeta.LeaderEpoch,
	})
	if fresh.Error != "" {
		t.Fatalf("current-epoch fetch failed: %s", fresh.Error)
	}
	if fresh.LeaderEpoch != newMeta.LeaderEpoch {
		t.Errorf("fetch response epoch = %d, want %d", fresh.LeaderEpoch, newMeta.LeaderEpoch)
	}
	if len(fresh.Records) != len(values) {
		t.Errorf("current-epoch fetch returned %d records, want %d", len(fresh.Records), len(values))
	}
}
