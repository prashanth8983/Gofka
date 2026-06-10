package streams_test

import (
	"bytes"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/pkg/broker"
	"github.com/prashanth8983/gofka/pkg/client"
	"github.com/prashanth8983/gofka/pkg/streams"
)

// newTestBroker spins up a standalone broker (pattern borrowed from
// pkg/broker/replication_test.go) and waits for Raft leadership. Streams
// tests use client ports 10300+ (raft = port+10000).
func newTestBroker(t *testing.T, name string, port int) *broker.Broker {
	t.Helper()
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", port+10000)
	logDir := t.TempDir()
	raftDir := t.TempDir()

	b, err := broker.NewBroker(name, addr, logDir, raftAddr, raftDir)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	if err := b.Start(true, []string{raftAddr}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { b.Stop() })

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if b.Consensus() != nil && b.Consensus().IsLeader() {
			return b
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("broker did not become Raft leader")
	return nil
}

func brokerAddr(port int) string { return fmt.Sprintf("127.0.0.1:%d", port) }

func mustCreateTopic(t *testing.T, b *broker.Broker, topic string, partitions int32) {
	t.Helper()
	if err := b.CreateTopicWithReplication(topic, partitions, 1); err != nil {
		t.Fatalf("create topic %s: %v", topic, err)
	}
}

func mustProduce(t *testing.T, b *broker.Broker, topic string, values ...string) {
	t.Helper()
	for _, v := range values {
		if _, err := b.ProduceMessageToPartition(topic, 0, []byte(v)); err != nil {
			t.Fatalf("produce %q to %s: %v", v, topic, err)
		}
	}
}

// waitTopicValues polls a topic's partition 0 until it holds want messages
// (or fails at the deadline) and returns them as strings.
func waitTopicValues(t *testing.T, b *broker.Broker, topic string, want int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last []string
	for time.Now().Before(deadline) {
		msgs, _, err := b.ConsumeBatch(topic, 0, 0, 1<<20)
		if err == nil {
			last = make([]string, len(msgs))
			for i, m := range msgs {
				last[i] = string(m)
			}
			if len(last) >= want {
				return last
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("topic %s: wanted %d messages, got %d: %v", topic, want, len(last), last)
	return nil
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// TestPipelineFilterMapTo: produce 10 records, keep the even-numbered ones,
// transform them, and assert the sink topic receives the transformed subset
// in order.
func TestPipelineFilterMapTo(t *testing.T) {
	const port = 10300
	b := newTestBroker(t, "streams-pipe", port)
	mustCreateTopic(t, b, "pipe-src", 1)
	mustCreateTopic(t, b, "pipe-sink", 1)

	var produced []string
	for i := 0; i < 10; i++ {
		produced = append(produced, fmt.Sprintf("v%d", i))
	}
	mustProduce(t, b, "pipe-src", produced...)

	builder := streams.NewBuilder(brokerAddr(port), streams.WithAppID("pipe-app"),
		streams.WithPollInterval(50*time.Millisecond))
	builder.Stream("pipe-src").
		Filter(func(r streams.Record) bool {
			n, err := strconv.Atoi(string(r.Value[1:]))
			return err == nil && n%2 == 0
		}).
		Map(func(r streams.Record) (streams.Record, error) {
			r.Value = append(append([]byte(nil), r.Value...), '!')
			return r, nil
		}).
		To("pipe-sink")

	app := builder.Build()
	if err := app.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer app.Close()

	got := waitTopicValues(t, b, "pipe-sink", 5, 20*time.Second)
	want := []string{"v0!", "v2!", "v4!", "v6!", "v8!"}
	if len(got) != len(want) {
		t.Fatalf("sink: got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("sink[%d] = %q, want %q (full: %v)", i, got[i], want[i], got)
		}
	}
}

// TestBranch: records route to the FIRST matching branch's sink; records
// matching no branch are dropped.
func TestBranch(t *testing.T) {
	const port = 10301
	b := newTestBroker(t, "streams-branch", port)
	mustCreateTopic(t, b, "br-src", 1)
	mustCreateTopic(t, b, "br-a", 1)
	mustCreateTopic(t, b, "br-b", 1)

	mustProduce(t, b, "br-src", "a1", "b1", "c1", "a2", "b2")

	builder := streams.NewBuilder(brokerAddr(port), streams.WithAppID("branch-app"),
		streams.WithPollInterval(50*time.Millisecond))
	branches := builder.Stream("br-src").Branch(
		func(r streams.Record) bool { return bytes.HasPrefix(r.Value, []byte("a")) },
		func(r streams.Record) bool { return bytes.HasPrefix(r.Value, []byte("b")) },
	)
	branches[0].To("br-a")
	branches[1].To("br-b")

	app := builder.Build()
	if err := app.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer app.Close()

	gotA := waitTopicValues(t, b, "br-a", 2, 20*time.Second)
	gotB := waitTopicValues(t, b, "br-b", 2, 20*time.Second)
	if len(gotA) != 2 || gotA[0] != "a1" || gotA[1] != "a2" {
		t.Errorf("branch a sink = %v, want [a1 a2]", gotA)
	}
	if len(gotB) != 2 || gotB[0] != "b1" || gotB[1] != "b2" {
		t.Errorf("branch b sink = %v, want [b1 b2]", gotB)
	}

	// "c1" matched no branch: give the app a beat, then confirm neither sink
	// grew beyond the expected records.
	time.Sleep(300 * time.Millisecond)
	if msgs, _, _ := b.ConsumeBatch("br-a", 0, 0, 1<<20); len(msgs) != 2 {
		t.Errorf("branch a sink has %d messages, want 2", len(msgs))
	}
	if msgs, _, _ := b.ConsumeBatch("br-b", 0, 0, 1<<20); len(msgs) != 2 {
		t.Errorf("branch b sink has %d messages, want 2", len(msgs))
	}
}

// aggTopology builds the shared keyed-count topology for the aggregate
// tests: re-key on the prefix before ':' and count records per key.
func aggTopology(addr string) (*streams.App, *streams.Table) {
	builder := streams.NewBuilder(addr, streams.WithAppID("agg-app"),
		streams.WithPollInterval(50*time.Millisecond))
	table := builder.Stream("agg-src").
		SelectKey(func(r streams.Record) []byte {
			if i := bytes.IndexByte(r.Value, ':'); i >= 0 {
				return r.Value[:i]
			}
			return r.Value
		}).
		Aggregate("agg-changelog", []byte("0"), func(state []byte, r streams.Record) []byte {
			n, _ := strconv.Atoi(string(state))
			return []byte(strconv.Itoa(n + 1))
		})
	return builder.Build(), table
}

func tableCount(table *streams.Table, key string) int {
	v, ok := table.Get([]byte(key))
	if !ok {
		return -1
	}
	n, err := strconv.Atoi(string(v))
	if err != nil {
		return -1
	}
	return n
}

// TestAggregateAndRestore: keyed counts over 3 keys, then a FRESH app
// instance restores the table from the changelog without reprocessing the
// source topic (counts stay correct instead of doubling).
func TestAggregateAndRestore(t *testing.T) {
	const port = 10302
	b := newTestBroker(t, "streams-agg", port)
	mustCreateTopic(t, b, "agg-src", 1)

	mustProduce(t, b, "agg-src", "k1:a", "k2:a", "k1:b", "k3:a", "k2:b", "k1:c")

	app1, table1 := aggTopology(brokerAddr(port))
	if err := app1.Start(); err != nil {
		t.Fatalf("Start app1: %v", err)
	}
	waitFor(t, 20*time.Second, "aggregated counts", func() bool {
		return tableCount(table1, "k1") == 3 &&
			tableCount(table1, "k2") == 2 &&
			tableCount(table1, "k3") == 1
	})
	app1.Close()

	// Fresh instance: state must come back from the changelog alone.
	app2, table2 := aggTopology(brokerAddr(port))
	if err := app2.Start(); err != nil {
		t.Fatalf("Start app2: %v", err)
	}
	defer app2.Close()

	// Start returns only after changelog replay, so state is immediately
	// queryable (Kafka Streams analog: store restored before tasks run).
	if got := tableCount(table2, "k1"); got != 3 {
		t.Errorf("restored k1 = %d, want 3", got)
	}
	if got := tableCount(table2, "k2"); got != 2 {
		t.Errorf("restored k2 = %d, want 2", got)
	}
	if got := tableCount(table2, "k3"); got != 1 {
		t.Errorf("restored k3 = %d, want 1", got)
	}

	// Prove the source was NOT reprocessed: counts must not double while the
	// app tails the source from its committed offsets.
	time.Sleep(500 * time.Millisecond)
	if got := tableCount(table2, "k1"); got != 3 {
		t.Errorf("k1 after restore = %d, want 3 (source must not be reprocessed)", got)
	}
	if got := tableCount(table2, "k2"); got != 2 {
		t.Errorf("k2 after restore = %d, want 2 (source must not be reprocessed)", got)
	}

	// And the topology still processes NEW source records after a restore.
	mustProduce(t, b, "agg-src", "k3:b")
	waitFor(t, 20*time.Second, "k3 count to advance", func() bool {
		return tableCount(table2, "k3") == 2
	})
}

// TestAtLeastOnceStopAndResume: a poisoned record with the default Stop
// handler halts the app with offsets committed only up to (not past) the
// poison; a restarted app resumes at exactly the poisoned record.
func TestAtLeastOnceStopAndResume(t *testing.T) {
	const port = 10303
	b := newTestBroker(t, "streams-poison", port)
	mustCreateTopic(t, b, "poison-src", 1)

	mustProduce(t, b, "poison-src", "ok0", "ok1", "poison", "ok3", "ok4")

	type capture struct {
		mu        sync.Mutex
		seen      []string // values entering the Map step
		delivered []string // values reaching the terminal ForEach
	}

	buildApp := func(cap *capture, opts ...streams.Option) *streams.App {
		opts = append([]streams.Option{
			streams.WithAppID("poison-app"),
			streams.WithPollInterval(50 * time.Millisecond),
		}, opts...)
		builder := streams.NewBuilder(brokerAddr(port), opts...)
		builder.Stream("poison-src").
			Map(func(r streams.Record) (streams.Record, error) {
				cap.mu.Lock()
				cap.seen = append(cap.seen, string(r.Value))
				cap.mu.Unlock()
				if string(r.Value) == "poison" {
					return r, fmt.Errorf("poisoned record")
				}
				return r, nil
			}).
			ForEach(func(r streams.Record) error {
				cap.mu.Lock()
				cap.delivered = append(cap.delivered, string(r.Value))
				cap.mu.Unlock()
				return nil
			})
		return builder.Build()
	}

	// Phase 1: default error handler (Stop).
	cap1 := &capture{}
	app1 := buildApp(cap1)
	if err := app1.Start(); err != nil {
		t.Fatalf("Start app1: %v", err)
	}
	waitFor(t, 20*time.Second, "app to stop on poisoned record", func() bool {
		return app1.Err() != nil
	})
	app1.Close()

	cap1.mu.Lock()
	delivered1 := append([]string(nil), cap1.delivered...)
	cap1.mu.Unlock()
	if len(delivered1) != 2 || delivered1[0] != "ok0" || delivered1[1] != "ok1" {
		t.Fatalf("delivered before stop = %v, want [ok0 ok1]", delivered1)
	}

	// Committed offset must be exactly 2: past ok0/ok1, NOT past the poison.
	cc := client.NewClusterClient(brokerAddr(port), 5*time.Second)
	defer cc.Close()
	off, err := cc.FetchOffset("streams-poison-app", "poison-src", 0)
	if err != nil {
		t.Fatalf("FetchOffset: %v", err)
	}
	if off != 2 {
		t.Fatalf("committed offset after stop = %d, want 2 (poison must not be committed)", off)
	}

	// Phase 2: restart with Continue — must resume AT the poisoned record,
	// skip it, and deliver the rest.
	cap2 := &capture{}
	app2 := buildApp(cap2, streams.WithErrorHandler(
		func(streams.Record, error) streams.Decision { return streams.Continue }))
	if err := app2.Start(); err != nil {
		t.Fatalf("Start app2: %v", err)
	}
	defer app2.Close()

	waitFor(t, 20*time.Second, "remaining records after resume", func() bool {
		cap2.mu.Lock()
		defer cap2.mu.Unlock()
		return len(cap2.delivered) >= 2
	})

	cap2.mu.Lock()
	seen2 := append([]string(nil), cap2.seen...)
	delivered2 := append([]string(nil), cap2.delivered...)
	cap2.mu.Unlock()

	if len(seen2) == 0 || seen2[0] != "poison" {
		t.Errorf("first record after resume = %v, want it to be the poisoned record", seen2)
	}
	if len(delivered2) != 2 || delivered2[0] != "ok3" || delivered2[1] != "ok4" {
		t.Errorf("delivered after resume = %v, want [ok3 ok4]", delivered2)
	}

	// All five offsets committed once the poison was skipped with Continue.
	waitFor(t, 10*time.Second, "offsets to reach end of topic", func() bool {
		off, err := cc.FetchOffset("streams-poison-app", "poison-src", 0)
		return err == nil && off == 5
	})
}

// TestAggregateRequiresSelectKey: Aggregate without a prior SelectKey is a
// topology error surfaced by Start.
func TestAggregateRequiresSelectKey(t *testing.T) {
	builder := streams.NewBuilder("127.0.0.1:1", streams.WithAppID("invalid-app"))
	builder.Stream("whatever").
		Aggregate("whatever-changelog", []byte("0"), func(state []byte, r streams.Record) []byte {
			return state
		})
	app := builder.Build()
	if err := app.Start(); err == nil {
		app.Close()
		t.Fatal("Start should fail for Aggregate without SelectKey")
	}
}
