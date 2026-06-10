package broker

import (
	"testing"
	"time"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// setupLeaderWithFollower manufactures a two-replica partition led by b with
// a phantom follower, reconciles the replica manager, and returns a fetch
// helper bound to the partition (epoch 3, follower "follower-1").
func setupLeaderWithFollower(t *testing.T, b *Broker, topic string) func(offset int64, maxWaitMs int32) *gofkav1.ReplicaFetchResponse {
	t.Helper()
	b.metadataStore.AddTopic(&metadata.Topic{Name: topic, NumPartitions: 1, ReplicationFactor: 2})
	b.metadataStore.AddPartition(&metadata.Partition{
		TopicName:   topic,
		ID:          0,
		Leader:      b.nodeID,
		Replicas:    []string{b.nodeID, "follower-1"},
		LeaderEpoch: 3,
		ISR:         []string{b.nodeID, "follower-1"},
	})
	if _, err := b.getOrCreateLogForPartition(topic, 0); err != nil {
		t.Fatal(err)
	}
	b.replicationManager.Reconcile()

	return func(offset int64, maxWaitMs int32) *gofkav1.ReplicaFetchResponse {
		return b.replicationManager.HandleReplicaFetch(&gofkav1.ReplicaFetchRequest{
			Topic:       topic,
			Partition:   0,
			FetchOffset: offset,
			MaxBytes:    1 << 20,
			ReplicaId:   "follower-1",
			LeaderEpoch: 3,
			MaxWaitMs:   maxWaitMs,
		})
	}
}

// TestLongPollFetchWakesOnAppend: a caught-up replica fetch with a wait
// budget must block until the leader appends, then return the new record —
// well before the budget expires.
func TestLongPollFetchWakesOnAppend(t *testing.T) {
	b := newTestBroker(t, "longpoll-wake", 10700)
	fetch := setupLeaderWithFollower(t, b, "lp-wake")
	log := b.getLog("lp-wake", 0)

	const appendDelay = 100 * time.Millisecond

	go func() {
		time.Sleep(appendDelay)
		if _, err := log.Append([]byte("wake")); err != nil {
			t.Errorf("append: %v", err)
			return
		}
		b.replicationManager.OnLeaderAppend("lp-wake", 0)
	}()

	start := time.Now()
	resp := fetch(0, 300) // caught up: LEO is 0
	elapsed := time.Since(start)

	if resp.Error != "" {
		t.Fatalf("fetch error: %v", resp.Error)
	}
	if len(resp.Records) != 1 {
		t.Fatalf("got %d records, want 1 (a timeout-empty return means the wakeup was missed)", len(resp.Records))
	}
	if elapsed < appendDelay-10*time.Millisecond {
		t.Errorf("fetch returned after %v, before the append at %v", elapsed, appendDelay)
	}
	if elapsed >= 280*time.Millisecond {
		t.Errorf("fetch took %v; want a prompt wake well before the 300ms budget", elapsed)
	}
}

// TestLongPollFetchTimesOutEmpty: with no data arriving, a caught-up fetch
// must hold for ~the requested wait and then return empty without error.
func TestLongPollFetchTimesOutEmpty(t *testing.T) {
	b := newTestBroker(t, "longpoll-timeout", 10701)
	fetch := setupLeaderWithFollower(t, b, "lp-timeout")

	start := time.Now()
	resp := fetch(0, 300)
	elapsed := time.Since(start)

	if resp.Error != "" {
		t.Fatalf("fetch error: %v", resp.Error)
	}
	if len(resp.Records) != 0 {
		t.Fatalf("got %d records, want 0", len(resp.Records))
	}
	if elapsed < 250*time.Millisecond {
		t.Errorf("fetch returned after %v; want it held for ~300ms", elapsed)
	}
	if elapsed > 900*time.Millisecond {
		t.Errorf("fetch took %v; want ~300ms", elapsed)
	}
}

// TestLongPollNoMissedWakeup races an append against the block 100 times: the
// data-arrival channel is captured before the LEO re-check, so whichever side
// wins, the fetch must come back with the record instead of timing out empty.
func TestLongPollNoMissedWakeup(t *testing.T) {
	b := newTestBroker(t, "longpoll-race", 10702)
	fetch := setupLeaderWithFollower(t, b, "lp-race")
	log := b.getLog("lp-race", 0)

	for i := 0; i < 100; i++ {
		offset := log.GetLogEndOffset()

		respCh := make(chan *gofkav1.ReplicaFetchResponse, 1)
		go func() {
			respCh <- fetch(offset, 300)
		}()

		// Append concurrently with the fetch — no synchronization, so the
		// append races the handler's LEO check and channel capture.
		if _, err := log.Append([]byte("race")); err != nil {
			t.Fatalf("iteration %d: append: %v", i, err)
		}
		b.replicationManager.OnLeaderAppend("lp-race", 0)

		resp := <-respCh
		if resp.Error != "" {
			t.Fatalf("iteration %d: fetch error: %v", i, resp.Error)
		}
		if len(resp.Records) == 0 {
			t.Fatalf("iteration %d: fetch returned empty — missed wakeup", i)
		}
	}
}

// TestFollowerFetcherLifecycle drives a partition through
// follower → leader → follower → removed and asserts exactly one fetcher
// goroutine exists while (and only while) this broker follows the partition.
func TestFollowerFetcherLifecycle(t *testing.T) {
	b := newTestBroker(t, "fetcher-life", 10703)
	rm := b.replicationManager

	waitFetchers := func(want int64, what string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if rm.activeFetchers() == want {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("after %s: activeFetchers=%d, want %d", what, rm.activeFetchers(), want)
	}

	waitFetchers(0, "startup")

	// Become follower: leader is a phantom remote broker (no address, so the
	// fetcher just backs off — the goroutine lifecycle is what's under test).
	setPartition := func(leader string) {
		b.metadataStore.AddTopic(&metadata.Topic{Name: "lifecycle", NumPartitions: 1, ReplicationFactor: 2})
		b.metadataStore.AddPartition(&metadata.Partition{
			TopicName:   "lifecycle",
			ID:          0,
			Leader:      leader,
			Replicas:    []string{b.nodeID, "remote-node"},
			LeaderEpoch: 1,
			ISR:         []string{b.nodeID, "remote-node"},
		})
	}

	setPartition("remote-node")
	rm.Reconcile()
	waitFetchers(1, "becoming follower")

	// Repeated reconciles and safety-net passes must not spawn duplicates.
	rm.Reconcile()
	rm.ensureFetchers()
	rm.ensureFetchers()
	time.Sleep(50 * time.Millisecond)
	if n := rm.activeFetchers(); n != 1 {
		t.Fatalf("after redundant reconcile/ensureFetchers: activeFetchers=%d, want 1", n)
	}

	// Role flip follower → leader stops the fetcher.
	setPartition(b.nodeID)
	rm.Reconcile()
	waitFetchers(0, "promotion to leader")
	if !rm.IsLeader("lifecycle", 0) {
		t.Fatal("expected to lead lifecycle-0 after promotion")
	}

	// Leader → follower starts a fresh fetcher.
	setPartition("remote-node")
	rm.Reconcile()
	waitFetchers(1, "demotion back to follower")

	// Removing the partition stops it again.
	b.metadataStore.RemoveTopic("lifecycle")
	rm.Reconcile()
	waitFetchers(0, "partition removal")
}
