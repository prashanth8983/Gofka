package broker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	logpkg "github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// (a) Becoming leader must record the leader epoch's start offset in the
// partition log's epoch checkpoint.
func TestLeaderEpochRecordedOnBecomingLeader(t *testing.T) {
	b := newTestBroker(t, "epoch-rec-broker", 9550)

	if err := b.CreateTopic("epochtrack", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	// Leadership is picked up (and the epoch start recorded) before any
	// records exist, so the epoch must start at offset 0.
	b.replicationManager.Reconcile()

	for i := 0; i < 3; i++ {
		if _, err := b.ProduceMessage("epochtrack", []byte("m")); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}
	b.replicationManager.Reconcile()

	p, _ := b.metadataStore.GetPartition("epochtrack", 0)
	if p == nil {
		t.Fatal("partition metadata missing")
	}

	log := b.getLog("epochtrack", 0)
	if log == nil {
		t.Fatal("partition log missing")
	}
	entries := log.EpochEntries()
	if len(entries) == 0 {
		t.Fatal("no epoch entries recorded on leader")
	}
	found := false
	for _, e := range entries {
		if e.Epoch == p.LeaderEpoch {
			found = true
			if e.StartOffset != 0 {
				t.Errorf("epoch %d start offset=%d, want 0", e.Epoch, e.StartOffset)
			}
		}
	}
	if !found {
		t.Errorf("epoch entries %+v do not contain current leader epoch %d", entries, p.LeaderEpoch)
	}

	// Reconciling again under the same epoch must not add entries.
	b.replicationManager.Reconcile()
	if again := log.EpochEntries(); len(again) != len(entries) {
		t.Errorf("epoch entries grew from %d to %d on idle reconcile", len(entries), len(again))
	}
}

// (b) The OffsetForLeaderEpoch handler must answer with the largest recorded
// epoch <= the requested one and that epoch's exclusive end offset.
func TestOffsetForLeaderEpochHandler(t *testing.T) {
	b := newTestBroker(t, "ofle-broker", 9551)

	b.metadataStore.AddTopic(&metadata.Topic{Name: "ofle", NumPartitions: 1, ReplicationFactor: 2})
	b.metadataStore.AddPartition(&metadata.Partition{
		TopicName:   "ofle",
		ID:          0,
		Leader:      b.nodeID,
		Replicas:    []string{b.nodeID, "follower-1"},
		LeaderEpoch: 5,
		ISR:         []string{b.nodeID, "follower-1"},
	})
	if _, err := b.getOrCreateLogForPartition("ofle", 0); err != nil {
		t.Fatal(err)
	}
	// Creates leader state and records epoch 5 starting at offset 0.
	b.replicationManager.Reconcile()

	log := b.getLog("ofle", 0)
	for i := 0; i < 10; i++ {
		if _, err := log.Append([]byte("m")); err != nil {
			t.Fatal(err)
		}
	}
	// Manufacture a second epoch in the history: epoch 7 starts at offset 6,
	// i.e. epoch 5 covers [0,6) and epoch 7 covers [6,10).
	if err := log.RecordEpochStart(7, 6); err != nil {
		t.Fatal(err)
	}

	w := &grpcBrokerWrapper{broker: b}
	query := func(epoch int32) *gofkav1.OffsetForLeaderEpochResponse {
		resp, err := w.OffsetForLeaderEpoch(context.Background(), &gofkav1.OffsetForLeaderEpochRequest{
			Topic:       "ofle",
			Partition:   0,
			LeaderEpoch: epoch,
		})
		if err != nil {
			t.Fatalf("OffsetForLeaderEpoch(%d): %v", epoch, err)
		}
		return resp
	}

	cases := []struct {
		name      string
		reqEpoch  int32
		wantEpoch int32
		wantEnd   int64
	}{
		{"exact older epoch", 5, 5, 6},
		{"exact latest epoch", 7, 7, 10},
		{"between recorded epochs", 6, 5, 6},
		{"older than all recorded", 3, -1, 10}, // no usable history -> -1 + LEO
		{"unknown higher epoch", 99, 7, 10},
	}
	for _, tc := range cases {
		resp := query(tc.reqEpoch)
		if resp.Error != "" {
			t.Errorf("%s: unexpected error %q", tc.name, resp.Error)
			continue
		}
		if resp.LeaderEpoch != tc.wantEpoch || resp.EndOffset != tc.wantEnd {
			t.Errorf("%s: got (epoch=%d, end=%d), want (epoch=%d, end=%d)",
				tc.name, resp.LeaderEpoch, resp.EndOffset, tc.wantEpoch, tc.wantEnd)
		}
	}

	// Not the leader -> error string set.
	resp, err := w.OffsetForLeaderEpoch(context.Background(), &gofkav1.OffsetForLeaderEpochRequest{
		Topic:       "not-led",
		Partition:   0,
		LeaderEpoch: 1,
	})
	if err != nil {
		t.Fatalf("OffsetForLeaderEpoch not-led: %v", err)
	}
	if resp.Error == "" {
		t.Error("expected not-leader error for partition this broker does not lead")
	}
}

// (c) Precise truncation: a follower holding records the leader's epoch
// history disowns must truncate to the leader-reported epoch end offset, and
// its own epoch checkpoint must drop entries past the truncation point.
func TestEpochDivergenceTruncation(t *testing.T) {
	newLog := func(t *testing.T) *logpkg.Log {
		t.Helper()
		l, err := logpkg.NewLogWithConfig(t.TempDir(), logpkg.DefaultLogConfig())
		if err != nil {
			t.Fatalf("NewLogWithConfig: %v", err)
		}
		return l
	}

	t.Run("truncates to leader epoch end", func(t *testing.T) {
		follower := newLog(t)
		// Records 0..9 written under epoch 1; the follower also recorded a
		// (divergent) epoch 2 starting at offset 8 from a deposed leader.
		if err := follower.RecordEpochStart(1, 0); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 10; i++ {
			if _, err := follower.Append([]byte("m")); err != nil {
				t.Fatal(err)
			}
		}
		if err := follower.RecordEpochStart(2, 8); err != nil {
			t.Fatal(err)
		}

		var queriedEpoch int32 = -100
		query := func(epoch int32) (int32, int64, error) {
			queriedEpoch = epoch
			// Leader's answer: it never had epoch 2; epoch 1 ends at 6.
			return 1, 6, nil
		}

		if err := truncateForEpochDivergence(follower, "t", 0, query); err != nil {
			t.Fatalf("truncateForEpochDivergence: %v", err)
		}
		if queriedEpoch != 2 {
			t.Errorf("queried leader with epoch %d, want the follower's last epoch 2", queriedEpoch)
		}
		if leo := follower.GetLogEndOffset(); leo != 6 {
			t.Errorf("LEO after truncation=%d, want 6", leo)
		}
		entries := follower.EpochEntries()
		if len(entries) != 1 || entries[0].Epoch != 1 || entries[0].StartOffset != 0 {
			t.Errorf("epoch entries after truncation=%+v, want [{1 0}]", entries)
		}
	})

	t.Run("no local history skips query", func(t *testing.T) {
		follower := newLog(t)
		for i := 0; i < 4; i++ {
			if _, err := follower.Append([]byte("m")); err != nil {
				t.Fatal(err)
			}
		}
		called := false
		query := func(int32) (int32, int64, error) {
			called = true
			return 0, 0, nil
		}
		if err := truncateForEpochDivergence(follower, "t", 0, query); err != nil {
			t.Fatal(err)
		}
		if called {
			t.Error("query must not run when the follower has no epoch history")
		}
		if leo := follower.GetLogEndOffset(); leo != 4 {
			t.Errorf("LEO=%d, want 4 (untouched)", leo)
		}
	})

	t.Run("leader without history does not truncate", func(t *testing.T) {
		follower := newLog(t)
		if err := follower.RecordEpochStart(1, 0); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			if _, err := follower.Append([]byte("m")); err != nil {
				t.Fatal(err)
			}
		}
		// foundEpoch -1 means "leader has no epoch info": fall back to the
		// LEO comparison instead of truncating here.
		query := func(int32) (int32, int64, error) { return -1, 2, nil }
		if err := truncateForEpochDivergence(follower, "t", 0, query); err != nil {
			t.Fatal(err)
		}
		if leo := follower.GetLogEndOffset(); leo != 5 {
			t.Errorf("LEO=%d, want 5 (untouched)", leo)
		}
	})

	t.Run("no truncation when leader end covers local log", func(t *testing.T) {
		follower := newLog(t)
		if err := follower.RecordEpochStart(1, 0); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			if _, err := follower.Append([]byte("m")); err != nil {
				t.Fatal(err)
			}
		}
		query := func(int32) (int32, int64, error) { return 1, 9, nil }
		if err := truncateForEpochDivergence(follower, "t", 0, query); err != nil {
			t.Fatal(err)
		}
		if leo := follower.GetLogEndOffset(); leo != 5 {
			t.Errorf("LEO=%d, want 5 (leader end past local LEO must not truncate)", leo)
		}
	})
}

// (d) The HW checkpoint must survive a broker restart: restored values are
// the GetHighWatermark floor and are capped at the partition's current LEO.
func TestHWCheckpointRestoredAcrossRestart(t *testing.T) {
	const port = 9553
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

	waitForLeader := func(b *Broker) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if b.consensus.IsLeader() {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("broker did not become Raft leader")
	}

	b1, err := NewBroker("hwckpt-broker", addr, logDir, raftAddr, raftDir)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	if err := b1.Start(true, []string{raftAddr}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitForLeader(b1)

	// Two partition logs created directly (kept out of cluster metadata so
	// no leader/follower state masks the checkpoint fallback after restart).
	lg0, err := b1.getOrCreateLogForPartition("ckpt", 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := lg0.Append([]byte("m")); err != nil {
			t.Fatal(err)
		}
	}
	lg1, err := b1.getOrCreateLogForPartition("ckpt", 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := lg1.Append([]byte("m")); err != nil {
			t.Fatal(err)
		}
	}

	rm1 := b1.replicationManager
	rm1.hwCheckpoint.set(partitionKey("ckpt", 0), 4)   // below LEO 5: restored as-is
	rm1.hwCheckpoint.set(partitionKey("ckpt", 1), 100) // above LEO 3: must be capped
	rm1.flushHWCheckpoint()

	ckptPath := filepath.Join(logDir, hwCheckpointFilename)
	if _, err := os.Stat(ckptPath); err != nil {
		t.Fatalf("checkpoint file not written: %v", err)
	}

	if err := b1.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// Restart on the same directories.
	b2, err := NewBroker("hwckpt-broker", addr, logDir, raftAddr, raftDir)
	if err != nil {
		t.Fatalf("NewBroker (restart): %v", err)
	}
	if err := b2.Start(true, []string{raftAddr}); err != nil {
		t.Fatalf("Start (restart): %v", err)
	}
	t.Cleanup(func() { b2.Stop() })
	waitForLeader(b2)

	// Reopen the logs from disk so the LEO cap is computable.
	rlg0, err := b2.getOrCreateLogForPartition("ckpt", 0)
	if err != nil {
		t.Fatal(err)
	}
	if leo := rlg0.GetLogEndOffset(); leo != 5 {
		t.Fatalf("recovered LEO for ckpt-0=%d, want 5", leo)
	}
	rlg1, err := b2.getOrCreateLogForPartition("ckpt", 1)
	if err != nil {
		t.Fatal(err)
	}
	if leo := rlg1.GetLogEndOffset(); leo != 3 {
		t.Fatalf("recovered LEO for ckpt-1=%d, want 3", leo)
	}

	if hw := b2.replicationManager.GetHighWatermark("ckpt", 0); hw != 4 {
		t.Errorf("restored HW for ckpt-0=%d, want 4 (checkpoint floor)", hw)
	}
	if hw := b2.replicationManager.GetHighWatermark("ckpt", 1); hw != 3 {
		t.Errorf("restored HW for ckpt-1=%d, want 3 (capped at LEO)", hw)
	}
}
