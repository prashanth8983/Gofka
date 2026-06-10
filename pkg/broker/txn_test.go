package broker

import (
	"os"
	"strings"
	"testing"
	"time"
)

// Transactions test suite. Single broker = its own transaction coordinator,
// partition leader, and (for staged offsets) group coordinator.

// produceTxn is a small helper around ProduceTxnRecord with acks=1.
func produceTxn(t *testing.T, b *Broker, topic string, partition int32, msg string, txnID string, epoch int32, seq int64) int64 {
	t.Helper()
	offset, err := b.ProduceTxnRecord(topic, partition, nil, []byte(msg), 0, 1, 2000, txnID, epoch, seq)
	if err != nil {
		t.Fatalf("ProduceTxnRecord(%q seq=%d): %v", msg, seq, err)
	}
	return offset
}

// consumeIso reads everything from offset 0 under the given isolation level.
func consumeIso(t *testing.T, b *Broker, topic string, readCommitted bool) (msgs []string, hw, lso int64) {
	t.Helper()
	raw, hw, lso, err := b.ConsumeBatchIsolation(topic, 0, 0, 1<<20, readCommitted)
	if err != nil {
		t.Fatalf("ConsumeBatchIsolation(readCommitted=%v): %v", readCommitted, err)
	}
	for _, m := range raw {
		msgs = append(msgs, string(m))
	}
	return msgs, hw, lso
}

// (a) InitProducerId bumps the epoch per transactional id and the data path
// fences produces carrying an older epoch (zombie fencing).
func TestTxnInitProducerIdEpochBumpAndFencing(t *testing.T) {
	b := newTestBroker(t, "txn-init-broker", 10200)

	pid1, epoch1, err := b.InitProducerID("txa", 60000)
	if err != nil {
		t.Fatalf("InitProducerID #1: %v", err)
	}
	if epoch1 != 0 {
		t.Errorf("first epoch = %d, want 0", epoch1)
	}
	if pid1 == "" {
		t.Fatal("empty producer id")
	}

	pid2, epoch2, err := b.InitProducerID("txa", 60000)
	if err != nil {
		t.Fatalf("InitProducerID #2: %v", err)
	}
	if pid2 != pid1 {
		t.Errorf("producer id changed across epochs: %q -> %q", pid1, pid2)
	}
	if epoch2 != epoch1+1 {
		t.Errorf("second epoch = %d, want %d", epoch2, epoch1+1)
	}

	if err := b.CreateTopic("txn-fence-topic", 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	// Zombie at the old epoch must be rejected on the data path.
	_, err = b.ProduceTxnRecord("txn-fence-topic", 0, nil, []byte("zombie"), 0, 1, 2000, "txa", epoch1, 0)
	if err == nil {
		t.Fatal("produce with stale epoch succeeded, want fenced error")
	}
	if !strings.Contains(err.Error(), "fenced") {
		t.Errorf("stale-epoch produce error = %q, want it to mention fencing", err)
	}

	// The current epoch produces fine.
	if _, err := b.ProduceTxnRecord("txn-fence-topic", 0, nil, []byte("fresh"), 0, 1, 2000, "txa", epoch2, 0); err != nil {
		t.Fatalf("produce with current epoch: %v", err)
	}

	// An idempotence-only session (empty transactional id) gets a synthetic
	// pid at epoch 0 and no durable state.
	anonPid, anonEpoch, err := b.InitProducerID("", 0)
	if err != nil {
		t.Fatalf("InitProducerID(\"\"): %v", err)
	}
	if anonPid == "" || anonEpoch != 0 {
		t.Errorf("idempotence-only init = (%q, %d), want non-empty pid at epoch 0", anonPid, anonEpoch)
	}
}

// (b) Records of an open transaction are invisible to read_committed (the
// LSO holds at the transaction's first offset) but visible to
// read_uncommitted; after EndTxn(commit) read_committed sees everything, the
// control marker never surfaces, and LSO == HW.
func TestTxnCommittedVisibility(t *testing.T) {
	b := newTestBroker(t, "txn-commit-broker", 10201)
	const topic = "txn-commit-topic"

	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	pid, epoch, err := b.InitProducerID("txb", 60000)
	if err != nil {
		t.Fatalf("InitProducerID: %v", err)
	}
	if err := b.AddPartitionsToTxn("txb", pid, epoch, topic, []int32{0}); err != nil {
		t.Fatalf("AddPartitionsToTxn: %v", err)
	}

	want := []string{"m0", "m1", "m2"}
	for i, m := range want {
		produceTxn(t, b, topic, 0, m, "txb", epoch, int64(i))
	}

	// Open transaction: read_committed sees nothing, LSO holds at 0.
	msgs, hw, lso := consumeIso(t, b, topic, true)
	if len(msgs) != 0 {
		t.Fatalf("read_committed saw %v before commit, want nothing", msgs)
	}
	if lso != 0 {
		t.Errorf("LSO = %d while txn open, want 0", lso)
	}
	if hw != 3 {
		t.Errorf("HW = %d, want 3", hw)
	}

	// read_uncommitted sees all three data records.
	msgs, _, _ = consumeIso(t, b, topic, false)
	if len(msgs) != 3 || msgs[0] != "m0" || msgs[1] != "m1" || msgs[2] != "m2" {
		t.Fatalf("read_uncommitted = %v, want %v", msgs, want)
	}

	if err := b.EndTxn("txb", pid, epoch, true); err != nil {
		t.Fatalf("EndTxn(commit): %v", err)
	}

	// Committed: both isolation levels see exactly the three data records
	// (the control marker at offset 3 never surfaces) and LSO == HW.
	for _, rc := range []bool{true, false} {
		msgs, hw, lso = consumeIso(t, b, topic, rc)
		if len(msgs) != 3 || msgs[0] != "m0" || msgs[1] != "m1" || msgs[2] != "m2" {
			t.Fatalf("after commit (readCommitted=%v) = %v, want %v", rc, msgs, want)
		}
	}
	if hw != 4 {
		t.Errorf("HW after commit = %d, want 4 (3 data + 1 marker)", hw)
	}
	if lso != hw {
		t.Errorf("LSO = %d != HW = %d after commit", lso, hw)
	}
}

// (c) Records of an aborted transaction are filtered for read_committed
// (interleaved non-transactional records remain visible) but visible to
// read_uncommitted; the control marker surfaces in neither mode.
func TestTxnAbortedFiltering(t *testing.T) {
	b := newTestBroker(t, "txn-abort-broker", 10202)
	const topic = "txn-abort-topic"

	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	pid, epoch, err := b.InitProducerID("txc", 60000)
	if err != nil {
		t.Fatalf("InitProducerID: %v", err)
	}
	if err := b.AddPartitionsToTxn("txc", pid, epoch, topic, []int32{0}); err != nil {
		t.Fatalf("AddPartitionsToTxn: %v", err)
	}

	produceTxn(t, b, topic, 0, "txn-0", "txc", epoch, 0) // offset 0
	if _, err := b.ProduceRecord(topic, 0, nil, []byte("plain"), 1, 2000, "", 0); err != nil { // offset 1
		t.Fatalf("non-txn produce: %v", err)
	}
	produceTxn(t, b, topic, 0, "txn-1", "txc", epoch, 1) // offset 2

	if err := b.EndTxn("txc", pid, epoch, false); err != nil {
		t.Fatalf("EndTxn(abort): %v", err)
	}

	// read_committed: only the non-transactional record.
	msgs, hw, lso := consumeIso(t, b, topic, true)
	if len(msgs) != 1 || msgs[0] != "plain" {
		t.Fatalf("read_committed after abort = %v, want [plain]", msgs)
	}
	if hw != 4 {
		t.Errorf("HW = %d, want 4 (3 data + 1 marker)", hw)
	}
	if lso != hw {
		t.Errorf("LSO = %d != HW = %d after abort", lso, hw)
	}

	// read_uncommitted: all three data records, no marker.
	msgs, _, _ = consumeIso(t, b, topic, false)
	if len(msgs) != 3 || msgs[0] != "txn-0" || msgs[1] != "plain" || msgs[2] != "txn-1" {
		t.Fatalf("read_uncommitted after abort = %v, want [txn-0 plain txn-1]", msgs)
	}
}

// (d) TxnOffsetCommit stages consumer-offset commits inside the transaction:
// applied on commit (visible via the offset manager), discarded on abort.
func TestTxnOffsetCommitEOS(t *testing.T) {
	b := newTestBroker(t, "txn-eos-broker", 10203)

	// Committed transaction: staged offset becomes visible.
	pid, epoch, err := b.InitProducerID("txd", 60000)
	if err != nil {
		t.Fatalf("InitProducerID: %v", err)
	}
	if err := b.TxnOffsetCommit("txd", pid, epoch, "eos-group", "src-topic", 0, 42); err != nil {
		t.Fatalf("TxnOffsetCommit: %v", err)
	}

	// Staged but not committed: not visible yet.
	if off, err := b.offsetManager.FetchOffset("eos-group", "src-topic", 0); err == nil {
		t.Fatalf("offset visible (%d) before EndTxn, want none", off)
	}

	if err := b.EndTxn("txd", pid, epoch, true); err != nil {
		t.Fatalf("EndTxn(commit): %v", err)
	}
	off, err := b.offsetManager.FetchOffset("eos-group", "src-topic", 0)
	if err != nil {
		t.Fatalf("FetchOffset after commit: %v", err)
	}
	if off != 42 {
		t.Errorf("committed offset = %d, want 42", off)
	}

	// Aborted transaction: staged offset is discarded.
	pid2, epoch2, err := b.InitProducerID("txd2", 60000)
	if err != nil {
		t.Fatalf("InitProducerID #2: %v", err)
	}
	if err := b.TxnOffsetCommit("txd2", pid2, epoch2, "eos-group-2", "src-topic", 0, 7); err != nil {
		t.Fatalf("TxnOffsetCommit #2: %v", err)
	}
	if err := b.EndTxn("txd2", pid2, epoch2, false); err != nil {
		t.Fatalf("EndTxn(abort): %v", err)
	}
	if off, err := b.offsetManager.FetchOffset("eos-group-2", "src-topic", 0); err == nil {
		t.Fatalf("aborted staged offset visible: %d", off)
	}
}

// (e) The janitor aborts transactions that exceed their timeout;
// read_committed never sees their records.
func TestTxnTimeoutAbort(t *testing.T) {
	b := newTestBroker(t, "txn-timeout-broker", 10204)
	const topic = "txn-timeout-topic"

	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	pid, epoch, err := b.InitProducerID("txe", 1000 /* 1s timeout */)
	if err != nil {
		t.Fatalf("InitProducerID: %v", err)
	}
	if err := b.AddPartitionsToTxn("txe", pid, epoch, topic, []int32{0}); err != nil {
		t.Fatalf("AddPartitionsToTxn: %v", err)
	}
	produceTxn(t, b, topic, 0, "doomed", "txe", epoch, 0)

	// While open: invisible to read_committed.
	if msgs, _, _ := consumeIso(t, b, topic, true); len(msgs) != 0 {
		t.Fatalf("read_committed saw %v while txn open", msgs)
	}

	// The janitor (1s tick) must abort after the 1s timeout: the LSO catches
	// up with the HW (abort marker appended) and the record stays invisible.
	deadline := time.Now().Add(20 * time.Second)
	aborted := false
	for time.Now().Before(deadline) {
		hw := b.replicationManager.GetHighWatermark(topic, 0)
		lso := b.LastStableOffset(topic, 0)
		if hw == 2 && lso == hw { // data record + abort marker
			aborted = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !aborted {
		t.Fatalf("janitor did not abort timed-out txn: hw=%d lso=%d",
			b.replicationManager.GetHighWatermark(topic, 0), b.LastStableOffset(topic, 0))
	}

	msgs, _, _ := consumeIso(t, b, topic, true)
	if len(msgs) != 0 {
		t.Fatalf("read_committed saw %v after timeout abort, want nothing", msgs)
	}
	// read_uncommitted still sees the (aborted) data record, no marker.
	msgs, _, _ = consumeIso(t, b, topic, false)
	if len(msgs) != 1 || msgs[0] != "doomed" {
		t.Fatalf("read_uncommitted = %v, want [doomed]", msgs)
	}

	// EndTxn from the producer now fails: the transaction is gone.
	if err := b.EndTxn("txe", pid, epoch, true); err == nil {
		t.Error("EndTxn(commit) after timeout abort succeeded, want error")
	}
}

// (f) Open-transaction state survives a broker restart: the partition
// sidecar restores the open-txn table (LSO still held), and the coordinator
// janitor — fed by replaying the on-disk __gofka_txn log — eventually aborts
// the orphaned transaction, after which LSO == HW.
//
// NOTE: Start(bootstrap=true) wipes Raft state by design in this codebase,
// so replicated METADATA does not survive an in-place single-node restart;
// partition LOGS (data, txn sidecars, __gofka_txn state records) do. The
// test therefore restarts with bootstrap, reopens the on-disk logs, and
// recreates the topic metadata — which is exactly the part transactions are
// not responsible for persisting.
func TestTxnRecoveryAcrossRestart(t *testing.T) {
	const (
		port  = 10205
		topic = "txn-recover-topic"
	)
	logDir := "/tmp/gofka/test-logs-" + itoa(port)
	raftDir := "/tmp/gofka/test-raft-" + itoa(port)
	raftAddr := "127.0.0.1:" + itoa(port+10000)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)
	t.Cleanup(func() {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	})

	start := func() *Broker {
		t.Helper()
		b, err := NewBroker("txn-recover-broker", ":"+itoa(port), logDir, raftAddr, raftDir)
		if err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		if err := b.Start(true, []string{raftAddr}); err != nil {
			t.Fatalf("Start: %v", err)
		}
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			if b.consensus.IsLeader() {
				return b
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("broker did not become Raft leader")
		return nil
	}

	b1 := start()
	if err := b1.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	pid, epoch, err := b1.InitProducerID("txf", 2000 /* 2s timeout */)
	if err != nil {
		t.Fatalf("InitProducerID: %v", err)
	}
	if err := b1.AddPartitionsToTxn("txf", pid, epoch, topic, []int32{0}); err != nil {
		t.Fatalf("AddPartitionsToTxn: %v", err)
	}
	produceTxn(t, b1, topic, 0, "r0", "txf", epoch, 0)
	produceTxn(t, b1, topic, 0, "r1", "txf", epoch, 1)

	if lso := b1.LastStableOffset(topic, 0); lso != 0 {
		t.Fatalf("pre-restart LSO = %d, want 0", lso)
	}

	if err := b1.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	// Restart on the same dirs.
	b2 := start()
	defer b2.Stop()

	// Reopen the on-disk partition log BEFORE recreating metadata so the
	// leader promotion restores the HW from the log/checkpoint, then
	// recreate the topic so this broker leads it again.
	if _, err := b2.getOrCreateLogForPartition(topic, 0); err != nil {
		t.Fatalf("reopen partition log: %v", err)
	}
	if err := b2.CreateTopic(topic, 1); err != nil {
		t.Fatalf("re-create topic metadata: %v", err)
	}
	b2.replicationManager.Reconcile()

	// The transaction is still open: the reloaded sidecar must hold the LSO
	// at the transaction's first offset while the HW covers both records.
	if hw := b2.replicationManager.GetHighWatermark(topic, 0); hw < 2 {
		t.Fatalf("post-restart HW = %d, want >= 2", hw)
	}
	if lso := b2.LastStableOffset(topic, 0); lso != 0 {
		t.Fatalf("post-restart LSO = %d, want 0 (open txn state lost?)", lso)
	}
	if msgs, _, _ := consumeIso(t, b2, topic, true); len(msgs) != 0 {
		t.Fatalf("read_committed saw %v for a still-open txn after restart", msgs)
	}

	// Re-provision the txn topic metadata (its on-disk partition logs, which
	// hold the durable transaction state, are replayed by the janitor).
	if err := b2.txnCoordinator.ensureTxnTopic(); err != nil {
		t.Fatalf("ensureTxnTopic after restart: %v", err)
	}

	// The janitor replays __gofka_txn, finds the orphaned ongoing
	// transaction past its 2s timeout, and aborts it: LSO catches up to the
	// HW and the records stay invisible to read_committed.
	deadline := time.Now().Add(30 * time.Second)
	recovered := false
	for time.Now().Before(deadline) {
		hw := b2.replicationManager.GetHighWatermark(topic, 0)
		lso := b2.LastStableOffset(topic, 0)
		if hw == 3 && lso == hw { // 2 data records + abort marker
			recovered = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !recovered {
		t.Fatalf("janitor did not abort orphaned txn after restart: hw=%d lso=%d",
			b2.replicationManager.GetHighWatermark(topic, 0), b2.LastStableOffset(topic, 0))
	}
	if msgs, _, _ := consumeIso(t, b2, topic, true); len(msgs) != 0 {
		t.Fatalf("read_committed saw %v after recovery abort, want nothing", msgs)
	}
}
