package broker

import (
	"testing"

	"github.com/prashanth8983/gofka/pkg/metadata"
)

// placementBroker constructs a minimal Broker whose metadataStore is seeded
// with the given brokers, sufficient to exercise placeTopic directly.
func placementBroker(t *testing.T, brokers ...*metadata.Broker) *Broker {
	t.Helper()
	ms := metadata.NewMetadataStore()
	for _, br := range brokers {
		ms.AddBroker(br)
	}
	nodeID := "test-node"
	if len(brokers) > 0 {
		nodeID = brokers[0].ID
	}
	return &Broker{nodeID: nodeID, metadataStore: ms}
}

// rackOf builds a brokerID -> rack lookup.
func rackOf(brokers ...*metadata.Broker) map[string]string {
	m := make(map[string]string, len(brokers))
	for _, br := range brokers {
		m[br.ID] = br.Rack
	}
	return m
}

func TestPlaceTopicRackAware_OneReplicaPerRack(t *testing.T) {
	brokers := []*metadata.Broker{
		{ID: "b1", Addr: ":9092", Rack: "r1"},
		{ID: "b2", Addr: ":9093", Rack: "r2"},
		{ID: "b3", Addr: ":9094", Rack: "r3"},
	}
	b := placementBroker(t, brokers...)
	racks := rackOf(brokers...)

	topic, partitions := b.placeTopic("orders", 9, 3)
	if topic.ReplicationFactor != 3 {
		t.Fatalf("replication factor=%d, want 3", topic.ReplicationFactor)
	}
	if len(partitions) != 9 {
		t.Fatalf("partitions=%d, want 9", len(partitions))
	}

	for _, p := range partitions {
		if len(p.Replicas) != 3 {
			t.Fatalf("partition %d has %d replicas, want 3", p.ID, len(p.Replicas))
		}
		seen := make(map[string]bool)
		for _, r := range p.Replicas {
			seen[racks[r]] = true
		}
		if len(seen) != 3 {
			t.Errorf("partition %d replicas %v span racks %v, want one replica per rack",
				p.ID, p.Replicas, seen)
		}
		if p.Leader != p.Replicas[0] {
			t.Errorf("partition %d leader=%s, want first replica %s", p.ID, p.Leader, p.Replicas[0])
		}
	}

	// Leadership must rotate across brokers, not pile onto one.
	leaders := make(map[string]int)
	for _, p := range partitions {
		leaders[p.Leader]++
	}
	if len(leaders) != 3 {
		t.Errorf("leaders spread over %d brokers (%v), want 3", len(leaders), leaders)
	}
}

func TestPlaceTopicRackAware_TwoRacksNeverColocated(t *testing.T) {
	brokers := []*metadata.Broker{
		{ID: "b1", Addr: ":9092", Rack: "east"},
		{ID: "b2", Addr: ":9093", Rack: "east"},
		{ID: "b3", Addr: ":9094", Rack: "west"},
		{ID: "b4", Addr: ":9095", Rack: "west"},
	}
	b := placementBroker(t, brokers...)
	racks := rackOf(brokers...)

	_, partitions := b.placeTopic("payments", 16, 2)
	if len(partitions) != 16 {
		t.Fatalf("partitions=%d, want 16", len(partitions))
	}

	usage := make(map[string]int)
	for _, p := range partitions {
		if len(p.Replicas) != 2 {
			t.Fatalf("partition %d has %d replicas, want 2", p.ID, len(p.Replicas))
		}
		if racks[p.Replicas[0]] == racks[p.Replicas[1]] {
			t.Errorf("partition %d has both replicas (%v) in rack %q",
				p.ID, p.Replicas, racks[p.Replicas[0]])
		}
		for _, r := range p.Replicas {
			usage[r]++
		}
	}

	// 16 partitions x 2 replicas over 4 brokers: each broker carries 8.
	for id, n := range usage {
		if n != 8 {
			t.Errorf("broker %s carries %d replicas, want 8 (usage=%v)", id, n, usage)
		}
	}
}

// TestPlaceTopicRackless_RegressionMatchesLegacy verifies that brokers
// without racks (or all in the same rack) get exactly the pre-rack
// round-robin assignment over sorted broker IDs.
func TestPlaceTopicRackless_RegressionMatchesLegacy(t *testing.T) {
	cases := []struct {
		name string
		rack string
	}{
		{"no racks", ""},
		{"single shared rack", "dc1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			brokers := []*metadata.Broker{
				{ID: "b3", Addr: ":9094", Rack: tc.rack},
				{ID: "b1", Addr: ":9092", Rack: tc.rack},
				{ID: "b2", Addr: ":9093", Rack: tc.rack},
			}
			b := placementBroker(t, brokers...)

			_, partitions := b.placeTopic("legacy", 6, 2)

			// Legacy algorithm: sorted IDs [b1 b2 b3]; partition i replicas
			// = ids[(i+j)%3].
			ids := []string{"b1", "b2", "b3"}
			for _, p := range partitions {
				for j := range p.Replicas {
					want := ids[(int(p.ID)+j)%len(ids)]
					if p.Replicas[j] != want {
						t.Errorf("partition %d replica[%d]=%s, want %s (legacy round-robin)",
							p.ID, j, p.Replicas[j], want)
					}
				}
			}
		})
	}
}

func TestPlaceTopic_ReplicationFactorCappedAtClusterSize(t *testing.T) {
	brokers := []*metadata.Broker{
		{ID: "b1", Addr: ":9092", Rack: "r1"},
		{ID: "b2", Addr: ":9093", Rack: "r2"},
	}
	b := placementBroker(t, brokers...)

	topic, partitions := b.placeTopic("small", 4, 5)
	if topic.ReplicationFactor != 2 {
		t.Fatalf("replication factor=%d, want capped 2", topic.ReplicationFactor)
	}
	for _, p := range partitions {
		if len(p.Replicas) != 2 {
			t.Errorf("partition %d has %d replicas, want 2", p.ID, len(p.Replicas))
		}
	}
}

func TestRackAlternatingBrokerOrder_UnbalancedRacks(t *testing.T) {
	// 3 brokers in rack a, 1 in rack b: the order must still be deterministic
	// and lead with rack alternation while brokers remain in both racks.
	order := rackAlternatingBrokerOrder([]*metadata.Broker{
		{ID: "a3", Rack: "ra"},
		{ID: "a1", Rack: "ra"},
		{ID: "b1", Rack: "rb"},
		{ID: "a2", Rack: "ra"},
	})
	want := []string{"a1", "b1", "a2", "a3"}
	if len(order) != len(want) {
		t.Fatalf("order=%v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order=%v, want %v", order, want)
		}
	}
}
