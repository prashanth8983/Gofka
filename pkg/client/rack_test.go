package client

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/pkg/broker"
)

func TestPickReadReplica(t *testing.T) {
	racks := map[string]string{
		"b1": "east",
		"b2": "west",
		"b3": "west",
		"b4": "", // rackless broker
	}

	cases := []struct {
		name       string
		leader     string
		isr        []string
		clientRack string
		want       string
	}{
		{
			name:       "follower in client rack preferred over remote leader",
			leader:     "b1",
			isr:        []string{"b1", "b2", "b3"},
			clientRack: "west",
			want:       "b2", // sorted-order deterministic among b2/b3
		},
		{
			name:       "leader in client rack wins even with same-rack follower",
			leader:     "b2",
			isr:        []string{"b1", "b2", "b3"},
			clientRack: "west",
			want:       "b2",
		},
		{
			name:       "no rack match falls back to leader",
			leader:     "b1",
			isr:        []string{"b1", "b2", "b3"},
			clientRack: "north",
			want:       "b1",
		},
		{
			name:       "empty ISR falls back to leader",
			leader:     "b1",
			isr:        nil,
			clientRack: "west",
			want:       "b1",
		},
		{
			name:       "empty client rack always uses leader",
			leader:     "b1",
			isr:        []string{"b1", "b2", "b3"},
			clientRack: "",
			want:       "b1",
		},
		{
			name:       "out-of-ISR same-rack replica is not eligible",
			leader:     "b1",
			isr:        []string{"b1"}, // b2/b3 fell out of sync
			clientRack: "west",
			want:       "b1",
		},
		{
			name:       "rackless brokers never match a rack",
			leader:     "b1",
			isr:        []string{"b1", "b4"},
			clientRack: "", // client also rackless: leader, not the "" match
			want:       "b1",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := pickReadReplica(tc.leader, tc.isr, racks, tc.clientRack)
			if got != tc.want {
				t.Errorf("pickReadReplica(leader=%s, isr=%v, clientRack=%q) = %s, want %s",
					tc.leader, tc.isr, tc.clientRack, got, tc.want)
			}
		})
	}
}

// TestConsumer_PreferClosestReplicaEndToEnd runs a real single-broker cluster
// with rack "r1" and a rack-aware consumer in the same rack. Degenerate (the
// leader IS the same-rack replica) but it proves the full path: rack travels
// broker -> metadata response -> replica selection -> fetch.
func TestConsumer_PreferClosestReplicaEndToEnd(t *testing.T) {
	const port = 9990
	addr := fmt.Sprintf(":%d", port)
	logDir := fmt.Sprintf("/tmp/gofka/client-rack-logs-%d", port)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", port+10000)
	raftDir := fmt.Sprintf("/tmp/gofka/client-rack-raft-%d", port)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)
	t.Cleanup(func() {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	})

	b, err := broker.NewBrokerWithConfig(&broker.Config{
		NodeID:   "rack-e2e-broker",
		Addr:     addr,
		LogDir:   logDir,
		RaftAddr: raftAddr,
		RaftDir:  raftDir,
		Rack:     "r1",
	})
	if err != nil {
		t.Fatalf("NewBrokerWithConfig: %v", err)
	}
	if err := b.Start(true, []string{raftAddr}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { b.Stop() })

	deadline := time.Now().Add(10 * time.Second)
	for !b.Consensus().IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("broker did not become Raft leader")
		}
		time.Sleep(100 * time.Millisecond)
	}

	const topic = "rack-e2e-topic"
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	want := []string{"m0", "m1", "m2"}
	for _, m := range want {
		if _, err := b.ProduceMessageToPartition(topic, 0, []byte(m)); err != nil {
			t.Fatalf("produce %q: %v", m, err)
		}
	}

	cc := NewClusterClient(fmt.Sprintf("127.0.0.1:%d", port), 10*time.Second)
	defer cc.Close()

	c := NewConsumer(cc, &ConsumerConfig{
		GroupID:              "rack-e2e-group",
		Topic:                topic,
		AutoCommit:           false,
		Timeout:              5 * time.Second,
		BatchSize:            100,
		PollTimeout:          100 * time.Millisecond,
		ClientRack:           "r1",
		PreferClosestReplica: true,
	})
	defer c.Close()

	if err := c.Subscribe(topic); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	seen := make(map[string]bool)
	pollDeadline := time.Now().Add(15 * time.Second)
	for len(seen) < len(want) && time.Now().Before(pollDeadline) {
		records, err := c.Poll()
		if err != nil {
			continue // transient while group/metadata settles
		}
		for _, r := range records {
			seen[string(r.Value)] = true
		}
	}
	for _, m := range want {
		if !seen[m] {
			t.Errorf("message %q not consumed (got %v)", m, seen)
		}
	}

	// The single broker is the leader AND matches the client rack: the
	// chosen target must be the leader, not flagged as a follower fetch.
	c.mu.RLock()
	follower := c.partitionFollower[0]
	leaderOnly := c.partitionLeaderOnly[0]
	c.mu.RUnlock()
	if follower {
		t.Error("single-broker fetch target flagged as follower; leader in client rack must be chosen")
	}
	if leaderOnly {
		t.Error("partition pinned leader-only without any follower fetch failure")
	}
}

// TestFailFetchTarget_FollowerFallsBackToLeader verifies the wedge-proofing:
// a fetch failure against a follower pins the partition to leader-only and
// clears the cached target so the next fetch re-resolves.
func TestFailFetchTarget_FollowerFallsBackToLeader(t *testing.T) {
	c := NewConsumer(nil, &ConsumerConfig{
		GroupID:              "ff",
		Topic:                "t",
		Timeout:              time.Second,
		PollTimeout:          10 * time.Millisecond,
		ClientRack:           "west",
		PreferClosestReplica: true,
	})
	defer c.cancel()

	c.mu.Lock()
	c.assignedPartitions = []int32{0}
	c.partitionLeaders[0] = "127.0.0.1:1" // pretend follower addr
	c.partitionFollower[0] = true
	c.mu.Unlock()

	c.failFetchTarget(0)

	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.partitionLeaderOnly[0] {
		t.Error("failed follower fetch did not pin partition to leader-only")
	}
	if c.partitionFollower[0] {
		t.Error("partitionFollower flag not cleared after follower failure")
	}
	if _, ok := c.partitionLeaders[0]; ok {
		t.Error("stale follower target not cleared; next fetch would not re-resolve to leader")
	}

	// A failure on a leader connection must NOT pin leader-only (it is just
	// a normal reconnect).
	c.mu.RUnlock()
	c.mu.Lock()
	c.partitionLeaders[1] = "127.0.0.1:1"
	c.partitionFollower[1] = false
	c.mu.Unlock()
	c.failFetchTarget(1)
	c.mu.RLock()
	if c.partitionLeaderOnly[1] {
		t.Error("leader fetch failure must not pin partition leader-only")
	}
}
