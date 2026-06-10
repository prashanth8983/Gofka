// Package integration contains the multi-node integration test harness for
// Gofka. It starts several brokers in-process on disjoint port ranges and
// exercises the multi-broker paths end-to-end: Raft cluster join,
// cross-broker replication, controller/partition failover, and coordinator
// proxying.
//
// Port layout per broker i (client port = basePort + 10*i):
//
//	client  basePort+10*i        (e.g. 9800, 9810, 9820)
//	gRPC    client + 1000        (e.g. 10800, ...)
//	metrics client + 2000        (e.g. 11800, ...)
//	raft    client + 10000       (e.g. 19800, ...)
//
// Tests in this package are sequential (no t.Parallel) and each test uses a
// distinct basePort so a slow teardown can never collide with the next test.
package integration

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/pkg/broker"
	"github.com/prashanth8983/gofka/pkg/network"
)

const pollInterval = 100 * time.Millisecond

// Cluster is a set of in-process brokers forming one Gofka cluster.
type Cluster struct {
	t        *testing.T
	basePort int
	brokers  []*broker.Broker
	stopped  []bool
}

// NodeID returns the node ID the harness assigns to broker index i. IDs sort
// in index order, so partition placement (round-robin over sorted IDs) is
// deterministic: partition 0 of the first topic is led by broker 0.
func NodeID(i int) string { return fmt.Sprintf("node-%d", i+1) }

func (c *Cluster) clientPort(i int) int { return c.basePort + 10*i }
func (c *Cluster) addr(i int) string    { return fmt.Sprintf("127.0.0.1:%d", c.clientPort(i)) }
func (c *Cluster) raftAddr(i int) string {
	return fmt.Sprintf("127.0.0.1:%d", c.clientPort(i)+10000)
}

// StartCluster starts n brokers: broker 0 bootstraps a single-node Raft
// cluster and the rest join it via broker 0's raft address. It returns once
// the Raft configuration contains all n voters. Cleanup (stop all brokers,
// ignoring errors) is registered on t.
func StartCluster(t *testing.T, n int, basePort int) *Cluster {
	t.Helper()
	c := &Cluster{
		t:        t,
		basePort: basePort,
		brokers:  make([]*broker.Broker, n),
		stopped:  make([]bool, n),
	}
	root := t.TempDir()

	t.Cleanup(func() {
		for i := n - 1; i >= 0; i-- {
			if c.brokers[i] != nil && !c.stopped[i] {
				_ = c.brokers[i].Stop() // best effort
				c.stopped[i] = true
			}
		}
	})

	for i := 0; i < n; i++ {
		logDir := filepath.Join(root, fmt.Sprintf("logs-%d", i))
		raftDir := filepath.Join(root, fmt.Sprintf("raft-%d", i))
		b, err := broker.NewBroker(NodeID(i), c.addr(i), logDir, c.raftAddr(i), raftDir)
		if err != nil {
			t.Fatalf("NewBroker(%d): %v", i, err)
		}
		c.brokers[i] = b

		if i == 0 {
			if err := b.Start(true, []string{c.raftAddr(0)}); err != nil {
				t.Fatalf("Start broker 0: %v", err)
			}
			// The bootstrap node must be Raft leader before joiners knock.
			c.WaitForController(20 * time.Second)
		} else {
			if err := b.Start(false, []string{c.raftAddr(0)}); err != nil {
				t.Fatalf("Start broker %d: %v", i, err)
			}
		}
	}

	c.waitUntil(45*time.Second, fmt.Sprintf("raft cluster to reach %d voters", n), func() bool {
		ci, ok := c.ControllerIndex()
		return ok && c.brokers[ci].Consensus().PeerCount() == n
	})
	return c
}

// Broker returns the broker at index i (may be stopped).
func (c *Cluster) Broker(i int) *broker.Broker { return c.brokers[i] }

// Stopped reports whether broker i has been stopped.
func (c *Cluster) Stopped(i int) bool { return c.stopped[i] }

// StopBroker stops broker i (idempotent, errors ignored).
func (c *Cluster) StopBroker(i int) {
	c.t.Helper()
	if c.stopped[i] {
		return
	}
	c.t.Logf("stopping broker %d (%s)", i, NodeID(i))
	if err := c.brokers[i].Stop(); err != nil {
		c.t.Logf("StopBroker(%d): %v (ignored)", i, err)
	}
	c.stopped[i] = true
}

// IndexOf maps a node ID back to its broker index, or -1.
func (c *Cluster) IndexOf(nodeID string) int {
	for i := range c.brokers {
		if NodeID(i) == nodeID {
			return i
		}
	}
	return -1
}

// ControllerIndex returns the index of the live broker that is currently the
// Raft leader, if any.
func (c *Cluster) ControllerIndex() (int, bool) {
	for i, b := range c.brokers {
		if b == nil || c.stopped[i] {
			continue
		}
		if b.Consensus() != nil && b.Consensus().IsLeader() {
			return i, true
		}
	}
	return -1, false
}

// WaitForController blocks until some live broker reports Raft leadership and
// returns its index.
func (c *Cluster) WaitForController(timeout time.Duration) int {
	c.t.Helper()
	idx := -1
	c.waitUntil(timeout, "a controller (raft leader) to emerge", func() bool {
		i, ok := c.ControllerIndex()
		if ok {
			idx = i
		}
		return ok
	})
	return idx
}

// WaitForBrokersRegistered blocks until every live broker's replicated
// metadata contains at least n registered brokers. (Checking every broker —
// not just the controller — also proves the add_broker commands actually
// went through Raft.)
func (c *Cluster) WaitForBrokersRegistered(n int, timeout time.Duration) {
	c.t.Helper()
	c.waitUntil(timeout, fmt.Sprintf("%d brokers registered in metadata on every broker", n), func() bool {
		for i, b := range c.brokers {
			if b == nil || c.stopped[i] {
				continue
			}
			if len(b.GetBrokers()) < n {
				return false
			}
		}
		return true
	})
}

// PartitionMeta returns partition metadata as seen by the first live broker.
func (c *Cluster) PartitionMeta(topic string, partition int32) (network.PartitionMetadata, bool) {
	for i, b := range c.brokers {
		if b == nil || c.stopped[i] {
			continue
		}
		for _, p := range b.GetPartitions(topic) {
			if p.ID == partition {
				return p, true
			}
		}
	}
	return network.PartitionMetadata{}, false
}

// WaitForPartitionLeader blocks until the partition has an assigned leader
// that is a live broker whose ReplicaManager also believes it leads the
// partition, and returns that broker's index.
func (c *Cluster) WaitForPartitionLeader(topic string, partition int32, timeout time.Duration) int {
	c.t.Helper()
	return c.waitForLeaderMatching(topic, partition, timeout, -1)
}

// WaitForNewPartitionLeader is WaitForPartitionLeader with the extra
// requirement that the partition's LeaderEpoch is strictly greater than
// oldEpoch (i.e. a failover has completed).
func (c *Cluster) WaitForNewPartitionLeader(topic string, partition int32, oldEpoch int32, timeout time.Duration) int {
	c.t.Helper()
	return c.waitForLeaderMatching(topic, partition, timeout, oldEpoch)
}

func (c *Cluster) waitForLeaderMatching(topic string, partition int32, timeout time.Duration, epochAbove int32) int {
	c.t.Helper()
	idx := -1
	desc := fmt.Sprintf("a live leader for %s-%d (epoch > %d)", topic, partition, epochAbove)
	c.waitUntil(timeout, desc, func() bool {
		meta, ok := c.PartitionMeta(topic, partition)
		if !ok || meta.Leader == "" || meta.LeaderEpoch <= epochAbove {
			return false
		}
		i := c.IndexOf(meta.Leader)
		if i < 0 || c.stopped[i] {
			return false
		}
		if !c.brokers[i].GetReplicationManager().IsLeader(topic, partition) {
			return false
		}
		idx = i
		return true
	})
	return idx
}

// WaitForISRSize blocks until the partition leader's live ISR view has at
// least n members (leader included).
func (c *Cluster) WaitForISRSize(topic string, partition int32, n int, timeout time.Duration) {
	c.t.Helper()
	c.waitUntil(timeout, fmt.Sprintf("ISR of %s-%d to reach %d", topic, partition, n), func() bool {
		meta, ok := c.PartitionMeta(topic, partition)
		if !ok || meta.Leader == "" {
			return false
		}
		i := c.IndexOf(meta.Leader)
		if i < 0 || c.stopped[i] {
			return false
		}
		return len(c.brokers[i].GetReplicationManager().GetISR(topic, partition)) >= n
	})
}

// WaitForHW blocks until broker i's local high-watermark for the partition
// reaches at least want.
func (c *Cluster) WaitForHW(i int, topic string, partition int32, want int64, timeout time.Duration) {
	c.t.Helper()
	c.waitUntil(timeout, fmt.Sprintf("broker %d HW of %s-%d >= %d", i, topic, partition, want), func() bool {
		return c.brokers[i].GetReplicationManager().GetHighWatermark(topic, partition) >= want
	})
}

// WaitForLEO blocks until broker i's local log end offset for the partition
// reaches at least want.
func (c *Cluster) WaitForLEO(i int, topic string, partition int32, want int64, timeout time.Duration) {
	c.t.Helper()
	c.waitUntil(timeout, fmt.Sprintf("broker %d LEO of %s-%d >= %d", i, topic, partition, want), func() bool {
		l := c.brokers[i].GetLog(topic, partition)
		return l != nil && l.GetLogEndOffset() >= want
	})
}

// CreateTopic creates a topic through the current controller and waits until
// every live broker sees it with all partitions assigned a leader. Creation
// is retried because a Raft apply can time out transiently.
func (c *Cluster) CreateTopic(name string, partitions, rf int32, timeout time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ci, ok := c.ControllerIndex()
		if ok {
			if err := c.brokers[ci].CreateTopicWithReplication(name, partitions, rf); err != nil {
				c.t.Logf("CreateTopicWithReplication(%s): %v (will retry)", name, err)
			}
		}
		if c.topicVisibleEverywhere(name, partitions) {
			return
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out creating topic %s (%d partitions, rf=%d)", name, partitions, rf)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (c *Cluster) topicVisibleEverywhere(name string, partitions int32) bool {
	for i, b := range c.brokers {
		if b == nil || c.stopped[i] {
			continue
		}
		ps := b.GetPartitions(name)
		if int32(len(ps)) != partitions {
			return false
		}
		for _, p := range ps {
			if p.Leader == "" {
				return false
			}
		}
	}
	return true
}

// ProduceAcksAll produces the given values to topic/partition on broker
// leaderIdx with acks=-1. Only errors that occur BEFORE the record is
// appended ("not leader", "not enough in-sync replicas", missing metadata)
// are retried; an ambiguous post-append failure (ISR wait timeout) fails the
// test instead of retrying, so a passing test guarantees no duplicates.
func (c *Cluster) ProduceAcksAll(leaderIdx int, topic string, partition int32, values []string, timeout time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for _, v := range values {
		for {
			_, err := c.brokers[leaderIdx].ProduceMessageWithAcksToPartition(topic, partition, []byte(v), -1, 15000)
			if err == nil {
				break
			}
			if !isPreAppendError(err) {
				c.t.Fatalf("acks=-1 produce of %q to %s-%d on broker %d failed non-retriably: %v",
					v, topic, partition, leaderIdx, err)
			}
			if time.Now().After(deadline) {
				c.t.Fatalf("acks=-1 produce of %q to %s-%d on broker %d still failing at deadline: %v",
					v, topic, partition, leaderIdx, err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
}

// isPreAppendError reports whether a produce error is known to occur before
// the record was appended to the leader log (and is therefore safe to retry
// without risking duplicates).
func isPreAppendError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "not leader for partition") ||
		strings.Contains(msg, "not enough in-sync replicas") ||
		strings.Contains(msg, "metadata not available") ||
		strings.Contains(msg, "not available yet") ||
		strings.Contains(msg, "does not exist for topic")
}

// waitUntil polls cond every pollInterval until it returns true or the
// timeout elapses (test fatal).
func (c *Cluster) waitUntil(timeout time.Duration, desc string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(pollInterval)
	}
	c.t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}
