// Broker-backed tests for the producer's async batching (linger) engine.
// Each test boots a real single-node broker (ports 10600+, reusing the
// startTestBroker helper from txn_client_test.go) and exercises ProduceAsync,
// linger/size flush triggers, error fan-out, mixed sync+async ordering, and
// Flush/Close draining over real TCP.
package client

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// asyncResult reads one ProduceResult with a timeout so a broken batcher
// fails the test instead of hanging it.
func asyncResult(t *testing.T, ch <-chan ProduceResult, timeout time.Duration) ProduceResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(timeout):
		t.Fatalf("no produce result within %v", timeout)
		return ProduceResult{}
	}
}

// 250 async messages on one partition must come back error-free with a
// contiguous offset run in submit order, and consume exactly 250 idempotence
// sequence numbers (a batch of N consumes base..base+N-1).
func TestProduceAsyncContiguousOffsets(t *testing.T) {
	const port = 10600
	const topic = "batch-async-topic"
	b := startTestBroker(t, "batch-async-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	p := NewProducer(cc, &ProducerConfig{
		Acks: 1, Timeout: 10 * time.Second, Retries: 3,
		BatchLinger:      2 * time.Millisecond,
		BatchMaxMessages: 100, // 250 messages => at least 3 requests
	})
	defer p.Close()

	const n = 250
	results := make([]<-chan ProduceResult, n)
	for i := 0; i < n; i++ {
		results[i] = p.ProduceAsync(topic, nil, []byte(fmt.Sprintf("v-%03d", i)))
	}

	offsets := make([]int64, n)
	for i, ch := range results {
		r := asyncResult(t, ch, 15*time.Second)
		if r.Err != nil {
			t.Fatalf("message %d failed: %v", i, r.Err)
		}
		offsets[i] = r.Offset
	}
	for i := range offsets {
		if offsets[i] != offsets[0]+int64(i) {
			t.Fatalf("offset[%d] = %d, want contiguous run %d+%d (submit order broken or fan-out wrong)",
				i, offsets[i], offsets[0], i)
		}
	}
	if offsets[0] != 0 {
		t.Errorf("first offset = %d, want 0", offsets[0])
	}

	p.mu.Lock()
	seq := p.sequences[topic+"-0"]
	p.mu.Unlock()
	if seq != n {
		t.Errorf("sequence after %d messages = %d, want %d (batching must consume one sequence per message)", n, seq, n)
	}
}

// A single async message must be flushed by the linger timer alone: the
// result arrives within roughly the linger, with no further sends.
func TestProduceAsyncLingerFlush(t *testing.T) {
	const port = 10601
	const topic = "batch-linger-topic"
	b := startTestBroker(t, "batch-linger-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	const linger = 30 * time.Millisecond
	p := NewProducer(cc, &ProducerConfig{
		Acks: 1, Timeout: 10 * time.Second, Retries: 3,
		BatchLinger: linger, // size limits stay at defaults (500 / 1MB)
	})
	defer p.Close()

	start := time.Now()
	r := asyncResult(t, p.ProduceAsync(topic, nil, []byte("lone")), 5*time.Second)
	elapsed := time.Since(start)
	if r.Err != nil {
		t.Fatalf("ProduceAsync: %v", r.Err)
	}
	if r.Offset != 0 {
		t.Errorf("offset = %d, want 0", r.Offset)
	}
	if elapsed < linger/2 {
		t.Errorf("result after %v, before the %v linger could plausibly expire (what flushed it?)", elapsed, linger)
	}
	if elapsed > 2*time.Second {
		t.Errorf("result after %v, linger flush (%v) apparently never fired", elapsed, linger)
	}
}

// With a 5s linger and BatchMaxMessages=10, nine messages must keep
// lingering, and the tenth must trip the size limit: all ten results arrive
// immediately, as one request, with contiguous offsets.
func TestProduceAsyncSizeTripFlush(t *testing.T) {
	const port = 10602
	const topic = "batch-size-topic"
	b := startTestBroker(t, "batch-size-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	p := NewProducer(cc, &ProducerConfig{
		Acks: 1, Timeout: 10 * time.Second, Retries: 3,
		BatchLinger:      5 * time.Second, // long: only the size limit can flush quickly
		BatchMaxMessages: 10,
	})
	defer p.Close()

	results := make([]<-chan ProduceResult, 0, 10)
	for i := 0; i < 9; i++ {
		results = append(results, p.ProduceAsync(topic, nil, []byte(fmt.Sprintf("v-%d", i))))
	}
	// Nine messages: under the limit, the batch must still be lingering.
	select {
	case r := <-results[0]:
		t.Fatalf("result %+v before the size limit tripped (linger is 5s)", r)
	case <-time.After(300 * time.Millisecond):
	}

	start := time.Now()
	results = append(results, p.ProduceAsync(topic, nil, []byte("v-9")))

	offsets := make([]int64, len(results))
	for i, ch := range results {
		r := asyncResult(t, ch, 5*time.Second)
		if r.Err != nil {
			t.Fatalf("message %d failed: %v", i, r.Err)
		}
		offsets[i] = r.Offset
	}
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Errorf("size-tripped batch took %v, want well under the 5s linger", elapsed)
	}
	for i := range offsets {
		if offsets[i] != int64(i) {
			t.Fatalf("offset[%d] = %d, want %d (single 10-message request should assign 0..9)", i, offsets[i], i)
		}
	}
}

// Every message of a failing batch must receive the same error: messages
// batched toward a partition that does not exist all fail after the retry
// path gives up.
func TestProduceAsyncErrorFanout(t *testing.T) {
	const port = 10603
	const topic = "batch-err-topic"
	b := startTestBroker(t, "batch-err-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	p := NewProducer(cc, &ProducerConfig{
		Acks: 1, Timeout: 2 * time.Second, Retries: 0, // fail fast
		BatchLinger: 5 * time.Millisecond,
	})
	defer p.Close()

	// Enqueue directly to a nonexistent partition (ProduceAsync would never
	// pick it): the whole batch must fail with one shared error.
	const n = 5
	results := make([]<-chan ProduceResult, n)
	for i := 0; i < n; i++ {
		results[i] = p.enqueue(topic, 7, nil, []byte(fmt.Sprintf("doomed-%d", i)), false)
	}

	var firstErr string
	for i, ch := range results {
		r := asyncResult(t, ch, 15*time.Second)
		if r.Err == nil {
			t.Fatalf("message %d unexpectedly succeeded at offset %d", i, r.Offset)
		}
		if i == 0 {
			firstErr = r.Err.Error()
			continue
		}
		if r.Err.Error() != firstErr {
			t.Errorf("message %d got error %q, message 0 got %q: a batch must fan out ONE error", i, r.Err, firstErr)
		}
	}
	if !strings.Contains(firstErr, "leader not found") && !strings.Contains(firstErr, "partition") {
		t.Logf("note: fan-out error was %q", firstErr)
	}
}

// Mixed synchronous and asynchronous sends from one caller must land on the
// partition in submit order: with a single partition, the offset of the i-th
// submitted message is exactly i.
func TestProduceMixedSyncAsyncOrdering(t *testing.T) {
	const port = 10604
	const topic = "batch-mixed-topic"
	b := startTestBroker(t, "batch-mixed-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	p := NewProducer(cc, &ProducerConfig{
		Acks: 1, Timeout: 10 * time.Second, Retries: 3,
		BatchLinger:      20 * time.Millisecond,
		BatchMaxMessages: 50,
	})
	defer p.Close()

	const n = 60
	offsets := make([]int64, n)
	async := make(map[int]<-chan ProduceResult)
	for i := 0; i < n; i++ {
		v := []byte(fmt.Sprintf("m-%02d", i))
		if i%5 == 4 {
			// Synchronous send: blocks until acknowledged, flushing the batch
			// it joined (with every async message submitted before it).
			var err error
			switch (i / 5) % 2 {
			case 0:
				offsets[i], err = p.ProduceToPartition(topic, 0, v)
			default:
				offsets[i], err = p.Produce(topic, v)
			}
			if err != nil {
				t.Fatalf("sync produce %d: %v", i, err)
			}
		} else {
			async[i] = p.ProduceAsync(topic, nil, v)
		}
	}
	for i, ch := range async {
		r := asyncResult(t, ch, 15*time.Second)
		if r.Err != nil {
			t.Fatalf("async produce %d: %v", i, r.Err)
		}
		offsets[i] = r.Offset
	}

	for i := range offsets {
		if offsets[i] != int64(i) {
			t.Fatalf("submit-order message %d landed at offset %d, want %d: per-partition order must be submit order under mixed sync/async", i, offsets[i], i)
		}
	}
}

// Flush must force out a batch that would otherwise linger for seconds, and
// return only once every pending result is delivered.
func TestProducerFlushDrainsPending(t *testing.T) {
	const port = 10605
	const topic = "batch-flush-topic"
	b := startTestBroker(t, "batch-flush-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	p := NewProducer(cc, &ProducerConfig{
		Acks: 1, Timeout: 10 * time.Second, Retries: 3,
		BatchLinger: 5 * time.Second, // Flush, not the linger, must trigger the send
	})
	defer p.Close()

	results := make([]<-chan ProduceResult, 3)
	for i := range results {
		results[i] = p.ProduceAsync(topic, nil, []byte(fmt.Sprintf("f-%d", i)))
	}

	start := time.Now()
	if err := p.Flush(3 * time.Second); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2500*time.Millisecond {
		t.Errorf("Flush took %v, should beat the 5s linger by far", elapsed)
	}
	for i, ch := range results {
		// Flush returned, so every result must already be buffered.
		r := asyncResult(t, ch, time.Second)
		if r.Err != nil {
			t.Fatalf("message %d failed: %v", i, r.Err)
		}
		if r.Offset != int64(i) {
			t.Errorf("offset[%d] = %d, want %d", i, r.Offset, i)
		}
	}
}

// BatchLinger == 0 disables batching: ProduceAsync degenerates to the sync
// path (resolved result, no batchers, no flusher goroutines) and the sync
// methods keep their direct path.
func TestProduceAsyncDisabledDegeneratesToSync(t *testing.T) {
	const port = 10606
	const topic = "batch-off-topic"
	b := startTestBroker(t, "batch-off-broker", port)
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	cc := newTestClusterClient(t, port)
	p := NewProducer(cc, &ProducerConfig{Acks: 1, Timeout: 10 * time.Second, Retries: 3}) // BatchLinger 0
	defer p.Close()

	r := asyncResult(t, p.ProduceAsync(topic, []byte("k"), []byte("v0")), 10*time.Second)
	if r.Err != nil {
		t.Fatalf("ProduceAsync (disabled): %v", r.Err)
	}
	if r.Offset != 0 {
		t.Errorf("offset = %d, want 0", r.Offset)
	}
	off, err := p.Produce(topic, []byte("v1"))
	if err != nil {
		t.Fatalf("Produce: %v", err)
	}
	if off != 1 {
		t.Errorf("sync offset = %d, want 1", off)
	}

	p.batchMu.Lock()
	nb := len(p.batchers)
	p.batchMu.Unlock()
	if nb != 0 {
		t.Errorf("%d partition batchers exist with batching disabled, want 0", nb)
	}
	if err := p.Flush(time.Second); err != nil {
		t.Errorf("Flush with batching disabled: %v", err)
	}
}
