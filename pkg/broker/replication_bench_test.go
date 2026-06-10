package broker

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

// BenchmarkAcksAllReplicated measures end-to-end acks=-1 produce latency on a
// real two-broker cluster (RF=2): the leader appends, the follower's
// long-poll fetch wakes and replicates, the follower's immediate next fetch
// reports the new LEO, and the HW advance releases the producer.
//
// Before long-poll replication (100ms follower fetch ticker) this was bounded
// by the poll interval, not the network: the follower picked up the record at
// the next tick (avg ~50ms) and only its SUBSEQUENT tick (+100ms) reported
// the new LEO that advances the HW — ~100-200ms (avg ~150ms) per op. With
// long-poll fetches the same chain is two back-to-back local RPC round trips,
// i.e. low single-digit milliseconds.

const (
	benchTopic      = "bench-acks"
	benchLeaderPort = 10750
	benchJoinerPort = 10760
)

var benchCluster struct {
	once   sync.Once
	leader *Broker
	err    error
}

// startBenchBroker mirrors newTestBroker but works without *testing.T and
// with explicit 127.0.0.1 addresses so the joiner can dial the bootstrap
// node. Brokers live until process exit (benchmark-only, set up once).
func startBenchBroker(name string, port int, bootstrap bool, joinRaftAddr string) (*Broker, error) {
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", port+10000)
	logDir := fmt.Sprintf("/tmp/gofka/bench-logs-%d", port)
	raftDir := fmt.Sprintf("/tmp/gofka/bench-raft-%d", port)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)

	br, err := NewBroker(name, addr, logDir, raftAddr, raftDir)
	if err != nil {
		return nil, fmt.Errorf("NewBroker(%s): %w", name, err)
	}
	peers := []string{joinRaftAddr}
	if bootstrap {
		peers = []string{raftAddr}
	}
	if err := br.Start(bootstrap, peers); err != nil {
		return nil, fmt.Errorf("Start(%s): %w", name, err)
	}
	return br, nil
}

func benchWait(timeout time.Duration, what string, cond func() bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %s", what)
}

// startBenchCluster brings up a two-broker cluster, creates an RF=2 topic,
// waits for ISR=2, and returns the partition leader.
func startBenchCluster() (*Broker, error) {
	b1, err := startBenchBroker("bench-node-1", benchLeaderPort, true, "")
	if err != nil {
		return nil, err
	}
	if err := benchWait(20*time.Second, "raft leadership on bootstrap node", func() bool {
		return b1.consensus.IsLeader()
	}); err != nil {
		return nil, err
	}

	b2, err := startBenchBroker("bench-node-2", benchJoinerPort, false,
		fmt.Sprintf("127.0.0.1:%d", benchLeaderPort+10000))
	if err != nil {
		return nil, err
	}
	if err := benchWait(30*time.Second, "both brokers registered", func() bool {
		return len(b1.GetBrokers()) >= 2 && len(b2.GetBrokers()) >= 2
	}); err != nil {
		return nil, err
	}

	// Topic creation goes through Raft; retry transient apply timeouts.
	if err := benchWait(30*time.Second, "topic creation", func() bool {
		if err := b1.CreateTopicWithReplication(benchTopic, 1, 2); err != nil {
			return false
		}
		p, ok := b1.metadataStore.GetPartition(benchTopic, 0)
		return ok && p != nil && p.Leader != ""
	}); err != nil {
		return nil, err
	}

	// Wait for the leader's replica manager to see the full ISR.
	var leader *Broker
	if err := benchWait(30*time.Second, "ISR of 2 on the partition leader", func() bool {
		for _, br := range []*Broker{b1, b2} {
			if br.replicationManager.IsLeader(benchTopic, 0) &&
				len(br.replicationManager.GetISR(benchTopic, 0)) == 2 {
				leader = br
				return true
			}
		}
		return false
	}); err != nil {
		return nil, err
	}
	return leader, nil
}

func BenchmarkAcksAllReplicated(b *testing.B) {
	benchCluster.once.Do(func() {
		benchCluster.leader, benchCluster.err = startBenchCluster()
	})
	if benchCluster.err != nil {
		b.Fatalf("bench cluster setup: %v", benchCluster.err)
	}
	leader := benchCluster.leader
	msg := []byte("acks-all-benchmark-payload-0123456789-0123456789-0123456789")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := leader.ProduceMessageWithAcksToPartition(benchTopic, 0, msg, -1, 15000); err != nil {
			b.Fatalf("acks=-1 produce %d: %v", i, err)
		}
	}
}
