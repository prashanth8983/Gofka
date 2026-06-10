// Broker-backed client tests for the transactional API and keyed wire
// produce. Each test spins a real single-node broker (its own controller,
// partition leader, transaction coordinator and group coordinator) on a
// dedicated port in the 10400+ range, and exercises the client over real
// TCP connections.
package client

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/pkg/broker"
)

// startTestBroker boots a standalone broker on the given client port (raft =
// port+10000) and waits for Raft leadership so produce/txn paths work.
func startTestBroker(t *testing.T, name string, port int) *broker.Broker {
	t.Helper()
	logDir := fmt.Sprintf("/tmp/gofka/client-txn-logs-%d", port)
	raftDir := fmt.Sprintf("/tmp/gofka/client-txn-raft-%d", port)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", port+10000)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)
	t.Cleanup(func() {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	})

	b, err := broker.NewBroker(name, fmt.Sprintf(":%d", port), logDir, raftAddr, raftDir)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	if err := b.Start(true, []string{raftAddr}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { b.Stop() })

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if b.Consensus().IsLeader() {
			return b
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("broker did not become Raft leader")
	return nil
}

func newTestClusterClient(t *testing.T, port int) *ClusterClient {
	t.Helper()
	cc := NewClusterClient(fmt.Sprintf("127.0.0.1:%d", port), 10*time.Second)
	t.Cleanup(func() { cc.Close() })
	return cc
}

// pollValues polls the consumer until want distinct values were seen or the
// timeout elapses, returning value -> times seen.
func pollValues(t *testing.T, c *Consumer, want int, timeout time.Duration) map[string]int {
	t.Helper()
	seen := make(map[string]int)
	total := 0
	deadline := time.Now().Add(timeout)
	for total < want && time.Now().Before(deadline) {
		records, err := c.Poll()
		if err != nil {
			continue // transient while the group settles
		}
		for _, r := range records {
			seen[string(r.Value)]++
			total++
		}
	}
	return seen
}

// Keyed wire produce: ProduceWithKey must transmit the key (Records
// encoding) so the broker stores it; unkeyed produces stay unkeyed.
func TestProducerKeyedRecordsStoredBrokerSide(t *testing.T) {
	const port = 10400
	const topic = "keyed-wire-topic"
	b := startTestBroker(t, "client-keyed-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	p := NewProducer(cc, nil)
	defer p.Close()

	keyedOffset, err := p.ProduceWithKey(topic, []byte("user-1"), []byte("v-keyed"))
	if err != nil {
		t.Fatalf("ProduceWithKey: %v", err)
	}
	unkeyedOffset, err := p.Produce(topic, []byte("v-unkeyed"))
	if err != nil {
		t.Fatalf("Produce: %v", err)
	}

	l := b.GetLog(topic, 0)
	if l == nil {
		t.Fatal("no log for partition 0")
	}

	key, value, err := l.ReadRecord(keyedOffset)
	if err != nil {
		t.Fatalf("ReadRecord(keyed): %v", err)
	}
	if !bytes.Equal(key, []byte("user-1")) {
		t.Errorf("stored key = %q, want %q (key lost on the wire)", key, "user-1")
	}
	if !bytes.Equal(value, []byte("v-keyed")) {
		t.Errorf("stored value = %q, want %q", value, "v-keyed")
	}

	key, value, err = l.ReadRecord(unkeyedOffset)
	if err != nil {
		t.Fatalf("ReadRecord(unkeyed): %v", err)
	}
	if len(key) != 0 {
		t.Errorf("unkeyed record stored key %q, want none", key)
	}
	if !bytes.Equal(value, []byte("v-unkeyed")) {
		t.Errorf("stored value = %q, want %q", value, "v-unkeyed")
	}
}

// CreateTopicWithConfig: config is validated and applied broker-side.
func TestCreateTopicWithConfig(t *testing.T) {
	const port = 10401
	b := startTestBroker(t, "client-cfg-broker", port)
	cc := newTestClusterClient(t, port)

	// Valid config: a tiny max.message.bytes must be enforced on produce.
	resp, err := cc.CreateTopicWithConfig("cfg-topic", 1, 1, map[string]string{
		"max.message.bytes": "64",
	})
	if err != nil {
		t.Fatalf("CreateTopicWithConfig: %v", err)
	}
	if !resp.Success {
		t.Fatalf("CreateTopicWithConfig not successful: %s", resp.Message)
	}

	if _, err := b.ProduceMessageToPartition("cfg-topic", 0, []byte(strings.Repeat("x", 200))); err == nil {
		t.Error("200-byte produce to topic with max.message.bytes=64 succeeded; config not applied")
	} else if !strings.Contains(err.Error(), "max message bytes") {
		t.Errorf("oversized produce error = %v, want max-message-bytes rejection", err)
	}
	if _, err := b.ProduceMessageToPartition("cfg-topic", 0, []byte("small")); err != nil {
		t.Errorf("small produce failed: %v", err)
	}

	// Invalid config key must be rejected, not silently dropped.
	resp, err = cc.CreateTopicWithConfig("cfg-bad-topic", 1, 1, map[string]string{
		"bogus.key": "1",
	})
	if err != nil {
		t.Fatalf("CreateTopicWithConfig(bad): %v", err)
	}
	if resp.Success {
		t.Error("unknown config key accepted, want rejection")
	}
	if !strings.Contains(resp.Message, "unknown topic config key") {
		t.Errorf("rejection message = %q, want it to mention the unknown key", resp.Message)
	}
}

// Transaction happy path: init/begin/produce x3/commit. A read_committed
// consumer sees nothing before the commit and exactly the three records
// after it.
func TestTxnProducerCommitVisibility(t *testing.T) {
	const port = 10402
	const topic = "txn-commit-client-topic"
	b := startTestBroker(t, "client-txn-commit-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	tp, err := NewTransactionalProducer(cc, &TxnProducerConfig{
		TransactionalID: "client-txn-commit",
	})
	if err != nil {
		t.Fatalf("NewTransactionalProducer: %v", err)
	}
	defer tp.Close()

	if err := tp.InitTransactions(); err != nil {
		t.Fatalf("InitTransactions: %v", err)
	}
	if err := tp.BeginTransaction(); err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	// Double-begin must fail.
	if err := tp.BeginTransaction(); !errors.Is(err, ErrTransactionInProgress) {
		t.Errorf("second BeginTransaction error = %v, want ErrTransactionInProgress", err)
	}

	want := []string{"t0", "t1", "t2"}
	for _, v := range want {
		if _, err := tp.Produce(topic, nil, []byte(v)); err != nil {
			t.Fatalf("Produce(%q): %v", v, err)
		}
	}

	rc := NewConsumer(cc, &ConsumerConfig{
		GroupID:       "txn-commit-rc-group",
		Topic:         topic,
		AutoCommit:    false,
		Timeout:       5 * time.Second,
		BatchSize:     100,
		PollTimeout:   100 * time.Millisecond,
		ReadCommitted: true,
	})
	defer rc.Close()
	if err := rc.Subscribe(topic); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Open transaction: read_committed must see nothing.
	if seen := pollValues(t, rc, 1, 3*time.Second); len(seen) != 0 {
		t.Fatalf("read_committed saw %v before commit, want nothing", seen)
	}

	if err := tp.CommitTransaction(); err != nil {
		t.Fatalf("CommitTransaction: %v", err)
	}

	seen := pollValues(t, rc, len(want), 15*time.Second)
	for _, v := range want {
		if seen[v] != 1 {
			t.Errorf("after commit, record %q seen %d times, want 1 (all: %v)", v, seen[v], seen)
		}
	}
	if len(seen) != len(want) {
		t.Errorf("after commit, read_committed saw %v, want exactly %v", seen, want)
	}
}

// Abort path: read_committed consumers never see the aborted records;
// read_uncommitted consumers do.
func TestTxnProducerAbortVisibility(t *testing.T) {
	const port = 10403
	const topic = "txn-abort-client-topic"
	b := startTestBroker(t, "client-txn-abort-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	tp, err := NewTransactionalProducer(cc, &TxnProducerConfig{
		TransactionalID: "client-txn-abort",
	})
	if err != nil {
		t.Fatalf("NewTransactionalProducer: %v", err)
	}
	defer tp.Close()

	if err := tp.InitTransactions(); err != nil {
		t.Fatalf("InitTransactions: %v", err)
	}
	if err := tp.BeginTransaction(); err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	doomed := []string{"d0", "d1"}
	for _, v := range doomed {
		if _, err := tp.Produce(topic, nil, []byte(v)); err != nil {
			t.Fatalf("Produce(%q): %v", v, err)
		}
	}
	if err := tp.AbortTransaction(); err != nil {
		t.Fatalf("AbortTransaction: %v", err)
	}

	// read_uncommitted sees the aborted data records.
	ru := NewConsumer(cc, &ConsumerConfig{
		GroupID:     "txn-abort-ru-group",
		Topic:       topic,
		AutoCommit:  false,
		Timeout:     5 * time.Second,
		BatchSize:   100,
		PollTimeout: 100 * time.Millisecond,
	})
	defer ru.Close()
	if err := ru.Subscribe(topic); err != nil {
		t.Fatalf("Subscribe(ru): %v", err)
	}
	seen := pollValues(t, ru, len(doomed), 15*time.Second)
	for _, v := range doomed {
		if seen[v] != 1 {
			t.Errorf("read_uncommitted: record %q seen %d times, want 1 (all: %v)", v, seen[v], seen)
		}
	}

	// read_committed sees nothing.
	rc := NewConsumer(cc, &ConsumerConfig{
		GroupID:       "txn-abort-rc-group",
		Topic:         topic,
		AutoCommit:    false,
		Timeout:       5 * time.Second,
		BatchSize:     100,
		PollTimeout:   100 * time.Millisecond,
		ReadCommitted: true,
	})
	defer rc.Close()
	if err := rc.Subscribe(topic); err != nil {
		t.Fatalf("Subscribe(rc): %v", err)
	}
	if seen := pollValues(t, rc, 1, 3*time.Second); len(seen) != 0 {
		t.Errorf("read_committed saw %v after abort, want nothing", seen)
	}

	// After the abort a new transaction on the same producer works.
	if err := tp.BeginTransaction(); err != nil {
		t.Fatalf("BeginTransaction after abort: %v", err)
	}
	if _, err := tp.Produce(topic, nil, []byte("alive")); err != nil {
		t.Fatalf("Produce after abort: %v", err)
	}
	if err := tp.CommitTransaction(); err != nil {
		t.Fatalf("CommitTransaction after abort: %v", err)
	}
	seen = pollValues(t, rc, 1, 15*time.Second)
	if seen["alive"] != 1 || len(seen) != 1 {
		t.Errorf("read_committed after follow-up commit = %v, want exactly {alive:1}", seen)
	}
}

// Fencing: a second producer initializing the same transactional id bumps
// the epoch; every subsequent operation of the first producer fails with
// ErrProducerFenced, permanently.
func TestTxnProducerFencing(t *testing.T) {
	const port = 10404
	const topic = "txn-fence-client-topic"
	b := startTestBroker(t, "client-txn-fence-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	const txnID = "client-txn-fence"

	tp1, err := NewTransactionalProducer(cc, &TxnProducerConfig{TransactionalID: txnID})
	if err != nil {
		t.Fatalf("NewTransactionalProducer #1: %v", err)
	}
	defer tp1.Close()
	if err := tp1.InitTransactions(); err != nil {
		t.Fatalf("InitTransactions #1: %v", err)
	}
	if err := tp1.BeginTransaction(); err != nil {
		t.Fatalf("BeginTransaction #1: %v", err)
	}
	if _, err := tp1.Produce(topic, nil, []byte("from-tp1")); err != nil {
		t.Fatalf("tp1 Produce: %v", err)
	}

	// Second producer with the SAME transactional id: bumps the epoch and
	// aborts tp1's open transaction.
	tp2, err := NewTransactionalProducer(cc, &TxnProducerConfig{TransactionalID: txnID})
	if err != nil {
		t.Fatalf("NewTransactionalProducer #2: %v", err)
	}
	defer tp2.Close()
	if err := tp2.InitTransactions(); err != nil {
		t.Fatalf("InitTransactions #2: %v", err)
	}
	if tp2.Epoch() != tp1.Epoch()+1 {
		t.Errorf("tp2 epoch = %d, want %d", tp2.Epoch(), tp1.Epoch()+1)
	}

	// tp1 is now a zombie: its next produce must fail with ErrProducerFenced.
	if _, err := tp1.Produce(topic, nil, []byte("zombie")); !errors.Is(err, ErrProducerFenced) {
		t.Fatalf("zombie Produce error = %v, want ErrProducerFenced", err)
	}
	// ... and so must every later operation (the failure is permanent).
	if err := tp1.CommitTransaction(); !errors.Is(err, ErrProducerFenced) {
		t.Errorf("zombie CommitTransaction error = %v, want ErrProducerFenced", err)
	}
	if err := tp1.BeginTransaction(); !errors.Is(err, ErrProducerFenced) {
		t.Errorf("zombie BeginTransaction error = %v, want ErrProducerFenced", err)
	}
	if err := tp1.SendOffsetsToTransaction("g", map[string]map[int32]int64{topic: {0: 1}}); !errors.Is(err, ErrProducerFenced) {
		t.Errorf("zombie SendOffsetsToTransaction error = %v, want ErrProducerFenced", err)
	}

	// The new session works: begin/produce/commit.
	if err := tp2.BeginTransaction(); err != nil {
		t.Fatalf("tp2 BeginTransaction: %v", err)
	}
	if _, err := tp2.Produce(topic, nil, []byte("from-tp2")); err != nil {
		t.Fatalf("tp2 Produce: %v", err)
	}
	if err := tp2.CommitTransaction(); err != nil {
		t.Fatalf("tp2 CommitTransaction: %v", err)
	}
}

// SendOffsetsToTransaction: offsets staged in a committed transaction become
// visible via FetchOffset; nothing is visible before the commit.
func TestTxnProducerSendOffsets(t *testing.T) {
	const port = 10405
	startTestBroker(t, "client-txn-offsets-broker", port)

	cc := newTestClusterClient(t, port)
	const group = "eos-client-group"
	const srcTopic = "eos-client-src"

	tp, err := NewTransactionalProducer(cc, &TxnProducerConfig{
		TransactionalID: "client-txn-offsets",
	})
	if err != nil {
		t.Fatalf("NewTransactionalProducer: %v", err)
	}
	defer tp.Close()

	if err := tp.InitTransactions(); err != nil {
		t.Fatalf("InitTransactions: %v", err)
	}

	// Outside a transaction the call must be rejected.
	if err := tp.SendOffsetsToTransaction(group, map[string]map[int32]int64{srcTopic: {0: 1}}); !errors.Is(err, ErrNoTransactionInProgress) {
		t.Errorf("SendOffsets outside txn error = %v, want ErrNoTransactionInProgress", err)
	}

	if err := tp.BeginTransaction(); err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := tp.SendOffsetsToTransaction(group, map[string]map[int32]int64{srcTopic: {0: 42}}); err != nil {
		t.Fatalf("SendOffsetsToTransaction: %v", err)
	}

	// Staged but uncommitted: not visible.
	if off, err := cc.FetchOffset(group, srcTopic, 0); err == nil && off >= 0 {
		t.Fatalf("staged offset visible (%d) before commit", off)
	}

	if err := tp.CommitTransaction(); err != nil {
		t.Fatalf("CommitTransaction: %v", err)
	}

	off, err := cc.FetchOffset(group, srcTopic, 0)
	if err != nil {
		t.Fatalf("FetchOffset after commit: %v", err)
	}
	if off != 42 {
		t.Errorf("committed offset = %d, want 42", off)
	}
}
