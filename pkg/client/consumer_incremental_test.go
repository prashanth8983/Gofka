package client

import (
	"errors"
	"net"
	"testing"
)

// seedAssignment installs a fake current assignment on the consumer: pipe
// connections, leader addresses and offsets for the given partitions.
// Returns the local (consumer-side) pipe ends keyed by partition.
func seedAssignment(t *testing.T, c *Consumer, partitions []int32, offsets map[int32]int64) map[int32]net.Conn {
	t.Helper()
	local := make(map[int32]net.Conn, len(partitions))
	c.mu.Lock()
	c.assignedPartitions = append([]int32(nil), partitions...)
	for _, p := range partitions {
		a, b := net.Pipe()
		t.Cleanup(func() { a.Close(); b.Close() })
		local[p] = a
		c.partitionConns[p] = a
		c.partitionLeaders[p] = "leader-for-partition"
		c.partitionOffsets[p] = offsets[p]
	}
	c.mu.Unlock()
	return local
}

func TestApplyAssignment_IncrementalDiff(t *testing.T) {
	c := newConsumerForTest(nil, nil)
	defer c.cancel()

	conns := seedAssignment(t, c, []int32{0, 1, 2}, map[int32]int64{0: 10, 1: 11, 2: 12})
	c.mu.Lock()
	c.nextPartitionIdx = 2
	c.mu.Unlock()

	// Apply {1,2,3}: partition 0 revoked, 1 and 2 retained, 3 newly assigned.
	fetched := make(map[int32]int64)
	c.applyAssignment([]int32{1, 2, 3}, func(p int32) int64 {
		fetched[p] = 42
		return 42
	})

	// Offsets must only be fetched for the NEWLY assigned partition.
	if len(fetched) != 1 || fetched[3] != 42 {
		t.Fatalf("fetchOffset calls = %v, want exactly {3:42}", fetched)
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	// Revoked partition 0: conn closed and removed, offset and leader gone.
	if _, ok := c.partitionConns[0]; ok {
		t.Error("revoked partition 0 still has a cached conn")
	}
	if _, err := conns[0].Write([]byte("x")); err == nil {
		t.Error("revoked partition 0's connection was not closed")
	}
	if _, ok := c.partitionOffsets[0]; ok {
		t.Error("revoked partition 0 still has an offset entry")
	}
	if _, ok := c.partitionLeaders[0]; ok {
		t.Error("revoked partition 0 still has a leader entry")
	}

	// Retained partitions 1,2: same conn pointers, offsets untouched.
	if c.partitionConns[1] != conns[1] {
		t.Error("retained partition 1's conn was replaced")
	}
	if c.partitionConns[2] != conns[2] {
		t.Error("retained partition 2's conn was replaced")
	}
	if c.partitionOffsets[1] != 11 || c.partitionOffsets[2] != 12 {
		t.Errorf("retained offsets changed: p1=%d p2=%d, want 11/12",
			c.partitionOffsets[1], c.partitionOffsets[2])
	}
	if c.partitionLeaders[1] == "" || c.partitionLeaders[2] == "" {
		t.Error("retained partitions lost their leader entries")
	}

	// Newly assigned partition 3: offset from fetchOffset, no conn yet
	// (dialed lazily on first fetch).
	if c.partitionOffsets[3] != 42 {
		t.Errorf("new partition 3 offset = %d, want 42", c.partitionOffsets[3])
	}
	if _, ok := c.partitionConns[3]; ok {
		t.Error("new partition 3 unexpectedly has a conn before first fetch")
	}

	// Assignment swapped, cursor still valid (2 % 3 == 2).
	if got := c.assignedPartitions; len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Errorf("assignedPartitions = %v, want [1 2 3]", got)
	}
	if c.nextPartitionIdx < 0 || c.nextPartitionIdx >= len(c.assignedPartitions) {
		t.Errorf("cursor %d out of range for %d partitions", c.nextPartitionIdx, len(c.assignedPartitions))
	}
}

func TestApplyAssignment_NegativeFetchOffsetClampsToZero(t *testing.T) {
	c := newConsumerForTest(nil, nil)
	defer c.cancel()

	c.applyAssignment([]int32{7}, func(p int32) int64 { return -1 })

	c.mu.RLock()
	defer c.mu.RUnlock()
	off, ok := c.partitionOffsets[7]
	if !ok || off != 0 {
		t.Fatalf("offset for partition 7 = %d (present=%v), want 0", off, ok)
	}
}

func TestApplyAssignment_ShrinkToEmpty(t *testing.T) {
	c := newConsumerForTest(nil, nil)
	defer c.cancel()

	conns := seedAssignment(t, c, []int32{0, 1}, map[int32]int64{0: 1, 1: 2})
	c.mu.Lock()
	c.nextPartitionIdx = 1
	c.mu.Unlock()

	c.applyAssignment(nil, nil)

	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.assignedPartitions) != 0 || len(c.partitionConns) != 0 ||
		len(c.partitionOffsets) != 0 || len(c.partitionLeaders) != 0 {
		t.Fatalf("state not fully revoked: parts=%v conns=%d offs=%v leaders=%v",
			c.assignedPartitions, len(c.partitionConns), c.partitionOffsets, c.partitionLeaders)
	}
	if c.nextPartitionIdx != 0 {
		t.Errorf("cursor = %d, want 0", c.nextPartitionIdx)
	}
	for p, conn := range conns {
		if _, err := conn.Write([]byte("x")); err == nil {
			t.Errorf("conn for revoked partition %d was not closed", p)
		}
	}
}

func TestApplyAssignment_RetainedPartitionKeepsServing(t *testing.T) {
	// A real (mock) partition server: the retained partition's connection
	// must survive the assignment swap and keep returning data. The mock
	// serves at most 5 messages per fetch, so seed 6 on the kept partition:
	// one fetch happens before the rebalance, leaving "k5" for after it.
	keep := newMockPartition(t, 1, [][]byte{
		[]byte("k0"), []byte("k1"), []byte("k2"), []byte("k3"), []byte("k4"), []byte("k5"),
	})
	drop := newMockPartition(t, 0, [][]byte{[]byte("gone")})
	defer keep.Stop()
	defer drop.Stop()

	c := newConsumerForTest(
		map[int32]string{0: drop.Addr(), 1: keep.Addr()},
		map[int32]int64{0: 0, 1: 0},
	)
	defer func() {
		c.mu.Lock()
		for _, conn := range c.partitionConns {
			conn.Close()
		}
		c.mu.Unlock()
		c.cancel()
	}()

	// Consume until both partitions have been fetched once (establishes conns).
	seen := make(map[string]bool)
	for i := 0; i < 10 && (!seen["gone"] || !seen["k0"]); i++ {
		records, err := c.Consume()
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		for _, r := range records {
			seen[string(r.Value)] = true
		}
	}
	c.mu.RLock()
	keptConn := c.partitionConns[1]
	c.mu.RUnlock()
	if keptConn == nil {
		t.Fatal("no cached conn for partition 1 before rebalance")
	}

	// Rebalance away partition 0; partition 1 is retained. fetchOffset must
	// not be consulted for retained partitions.
	c.applyAssignment([]int32{1}, func(p int32) int64 {
		t.Errorf("fetchOffset called for retained partition %d", p)
		return 0
	})

	// Partition 1 must keep serving on the SAME connection, from where it
	// left off (offset already advanced past k0..k4).
	var got []Record
	for i := 0; i < 10 && len(got) == 0; i++ {
		records, err := c.Consume()
		if err != nil {
			t.Fatalf("Consume after rebalance: %v", err)
		}
		got = records
	}
	if len(got) != 1 || string(got[0].Value) != "k5" {
		t.Fatalf("post-rebalance records = %+v, want single 'k5'", got)
	}
	c.mu.RLock()
	sameConn := c.partitionConns[1] == keptConn
	c.mu.RUnlock()
	if !sameConn {
		t.Error("retained partition 1's connection was replaced during rebalance")
	}
}

func TestIsRebalanceError(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{nil, false},
		{errors.New("heartbeat failed: rebalance in progress: group g is rebalancing (generation 4)"), true},
		{errors.New("heartbeat failed: rebalance in progress: generation mismatch: expected 2, got 1"), true},
		{errors.New("generation mismatch: expected 2, got 1"), true},
		{errors.New("connection refused"), false},
		{errors.New("member m not found in group g"), false},
	}
	for _, tc := range cases {
		if got := isRebalanceError(tc.err); got != tc.want {
			t.Errorf("isRebalanceError(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
