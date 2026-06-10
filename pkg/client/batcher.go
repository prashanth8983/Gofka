// Async batching (linger) for the Producer.
//
// Without batching the native client pays one TCP round trip per message,
// which caps single-partition throughput at 1/RTT. The batcher amortizes the
// round trip: messages submitted via ProduceAsync (and, with an immediate-
// flush hint, the synchronous Produce* methods) are accumulated per
// (topic, partition) and shipped as ONE produce request when the linger
// window expires, a size limit (BatchMaxMessages / BatchMaxBytes) trips, or a
// synchronous caller asks for an immediate flush.
//
// Guarantees:
//
//   - Ordering: each partition has exactly one accumulator with one flusher
//     goroutine. Messages enter the partition queue in submit order and are
//     cut into requests front-to-back, and the flusher sends requests
//     sequentially through the existing per-partition in-flight lock — so a
//     partition's log order equals submit order, regardless of sync/async mix.
//   - Sequencing (idempotence): a request of N messages is sent through
//     Producer.produceToPartitionOpts, which consumes sequence numbers
//     base..base+N-1 under the partition lock exactly like the sync path;
//     retries reuse the same base sequence so broker-side dedup stays sound.
//   - Offsets: the broker appends a request's messages contiguously and
//     returns the LAST offset; produceToPartitionOpts translates that to the
//     FIRST offset and the flusher fans out firstOffset+i to the i-th result
//     channel of the batch.
//   - Errors: if a request fails after the producer's full retry/backoff/
//     resync logic, the same error is delivered to every result channel of
//     the batch.
//
// Transactional produces never go through the batcher: the transactional
// producer calls produceToPartitionOpts directly, keeping its synchronous
// one-at-a-time semantics.
package client

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// ErrProducerClosed is delivered to messages that were still pending when the
// producer was closed (after Close's bounded flush window).
var ErrProducerClosed = errors.New("producer is closed")

// ProduceResult is the outcome of one asynchronously produced message:
// the assigned offset, or the error that failed its batch.
type ProduceResult struct {
	Offset int64
	Err    error
}

// pendingMsg is one buffered message plus its result channel. flushNow marks
// messages submitted by synchronous callers: the batch they join is flushed
// immediately instead of waiting out the linger.
type pendingMsg struct {
	key      []byte
	value    []byte
	res      chan ProduceResult // buffered (1); delivery never blocks
	flushNow bool
}

// partitionBatcher accumulates messages for one (topic, partition) and owns
// the single flusher goroutine that ships them.
type partitionBatcher struct {
	p         *Producer
	topic     string
	partition int32

	mu      sync.Mutex
	queue   []pendingMsg // submit order; guarded by mu
	bytes   int          // sum of len(value) over queue
	urgent  int          // queued messages with flushNow set
	stopped bool         // set on shutdown; submits fail afterwards

	notify    chan struct{} // cap 1: "queue grew"
	flushHint chan struct{} // cap 1: "flush whatever is queued now" (Flush/Close)

	// pending counts messages submitted but with no result delivered yet
	// (queued or in flight). Flush waits for it to reach zero.
	pending atomic.Int64
}

// ProduceAsync submits one message for asynchronous, batched delivery and
// returns a buffered channel that receives exactly one ProduceResult (the
// assigned offset, or the error that failed the message's batch).
//
// The message joins the per-partition batch, which is flushed when the
// linger (ProducerConfig.BatchLinger) expires after the first message
// entered the batch, or earlier when BatchMaxMessages/BatchMaxBytes trips.
// Partition selection matches ProduceWithKey: keyed messages hash, nil keys
// round-robin. With batching disabled (BatchLinger == 0) the call degenerates
// to the synchronous path: it blocks for the round trip and returns the
// already-resolved result.
//
// The batcher's queue is unbounded; callers producing faster than the broker
// acknowledges should bound their number of outstanding results (read them
// in windows) to bound memory.
func (p *Producer) ProduceAsync(topic string, key, value []byte) <-chan ProduceResult {
	if !p.batchingEnabled() {
		res := make(chan ProduceResult, 1)
		offset, err := p.ProduceWithKey(topic, key, value)
		res <- ProduceResult{Offset: offset, Err: err}
		return res
	}
	numPartitions, err := p.partitionCount(topic)
	if err != nil {
		res := make(chan ProduceResult, 1)
		res <- ProduceResult{Err: err}
		return res
	}
	partition := p.partitionFor(key, numPartitions)
	return p.enqueue(topic, partition, key, value, false)
}

// Flush triggers an immediate flush of every partition batch and blocks until
// all messages submitted before (and during) the call have a delivered
// result, or the timeout elapses. Returns nil when fully drained. A failed
// batch counts as drained — its messages got their (error) results.
func (p *Producer) Flush(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var pending int64
		for _, b := range p.snapshotBatchers() {
			b.hintFlush() // re-hint each round: new batches form while draining
			pending += b.pending.Load()
		}
		if pending == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("flush timed out after %v with %d message(s) still pending", timeout, pending)
		}
		time.Sleep(time.Millisecond)
	}
}

// batchingEnabled reports whether the linger-based batcher is active.
func (p *Producer) batchingEnabled() bool { return p.batchLinger > 0 }

// enqueue routes one message into its partition batcher and returns the
// result channel. flushNow requests an immediate flush of the joined batch
// (synchronous callers).
func (p *Producer) enqueue(topic string, partition int32, key, value []byte, flushNow bool) <-chan ProduceResult {
	res := make(chan ProduceResult, 1)
	p.batcherFor(topic, partition).submit(pendingMsg{key: key, value: value, res: res, flushNow: flushNow})
	return res
}

// batcherFor returns the partition's batcher, lazily creating it and starting
// its flusher goroutine on first use. The read path (every message) only
// takes the read lock; creation is rare.
func (p *Producer) batcherFor(topic string, partition int32) *partitionBatcher {
	key := topic + "-" + strconv.Itoa(int(partition))
	p.batchMu.RLock()
	b, ok := p.batchers[key]
	p.batchMu.RUnlock()
	if ok {
		return b
	}

	p.batchMu.Lock()
	defer p.batchMu.Unlock()
	b, ok = p.batchers[key]
	if !ok {
		b = &partitionBatcher{
			p:         p,
			topic:     topic,
			partition: partition,
			notify:    make(chan struct{}, 1),
			flushHint: make(chan struct{}, 1),
		}
		if p.ctx.Err() != nil {
			b.stopped = true // producer already closed: fail every submit
		} else {
			p.flusherWG.Add(1)
			go b.run()
		}
		p.batchers[key] = b
	}
	return b
}

// snapshotBatchers returns the current batchers without holding the lock
// during iteration by callers.
func (p *Producer) snapshotBatchers() []*partitionBatcher {
	p.batchMu.Lock()
	defer p.batchMu.Unlock()
	bs := make([]*partitionBatcher, 0, len(p.batchers))
	for _, b := range p.batchers {
		bs = append(bs, b)
	}
	return bs
}

// stopBatchers wakes every flusher (the producer context is already
// cancelled) and waits for them to drain or fail their queues and exit.
func (p *Producer) stopBatchers() {
	for _, b := range p.snapshotBatchers() {
		b.hintFlush()
	}
	p.flusherWG.Wait()
}

// hintFlush nudges the flusher to ship whatever is queued without waiting
// out the linger. Non-blocking; a pending hint is enough.
func (b *partitionBatcher) hintFlush() {
	select {
	case b.flushHint <- struct{}{}:
	default:
	}
}

// submit appends one message to the queue in caller order. After shutdown it
// fails the message immediately with ErrProducerClosed.
func (b *partitionBatcher) submit(m pendingMsg) {
	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		m.res <- ProduceResult{Err: ErrProducerClosed}
		return
	}
	b.pending.Add(1)
	b.queue = append(b.queue, m)
	b.bytes += len(m.value)
	if m.flushNow {
		b.urgent++
	}
	b.mu.Unlock()
	select {
	case b.notify <- struct{}{}:
	default:
	}
}

// run is the partition's flusher loop: wait for a first message, linger (or
// trip on size / a sync caller's flush-now / an explicit flush hint), then
// cut the head of the queue into one produce request and fan the offsets (or
// the single error) out to the batch's result channels.
func (b *partitionBatcher) run() {
	defer b.p.flusherWG.Done()
	for {
		// Phase 1: wait until the queue is non-empty (or the producer closes).
		for {
			b.mu.Lock()
			n := len(b.queue)
			b.mu.Unlock()
			if n > 0 {
				break
			}
			select {
			case <-b.notify:
			case <-b.flushHint:
			case <-b.p.ctx.Done():
				b.shutdown()
				return
			}
		}

		// Phase 2: linger. The window starts now — when the first message of
		// the new batch is in — and ends early when a limit trips, a flush-now
		// message is queued, or a flush is requested.
		lingerTimer := time.NewTimer(b.p.batchLinger)
	wait:
		for {
			b.mu.Lock()
			tripped := b.urgent > 0 ||
				len(b.queue) >= b.p.batchMaxMsgs ||
				b.bytes >= b.p.batchMaxBytes
			b.mu.Unlock()
			if tripped {
				break
			}
			select {
			case <-b.notify: // queue grew: re-check the limits
			case <-lingerTimer.C:
				break wait
			case <-b.flushHint:
				break wait
			case <-b.p.ctx.Done():
				break wait // closing: ship what we have, best effort
			}
		}
		lingerTimer.Stop()

		// Phase 3: cut one request off the head of the queue and send it.
		b.sendBatch(b.cut())
	}
}

// cut removes and returns the head of the queue, capped at BatchMaxMessages
// and (past the first message) BatchMaxBytes.
func (b *partitionBatcher) cut() []pendingMsg {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.queue) == 0 {
		return nil
	}
	n, size := 0, 0
	for n < len(b.queue) && n < b.p.batchMaxMsgs {
		size += len(b.queue[n].value)
		n++
		if size >= b.p.batchMaxBytes {
			break // always include at least one message
		}
	}
	batch := make([]pendingMsg, n)
	copy(batch, b.queue[:n])
	// Shift the remainder down in place, releasing references in the tail.
	rest := copy(b.queue, b.queue[n:])
	for i := rest; i < len(b.queue); i++ {
		b.queue[i] = pendingMsg{}
	}
	b.queue = b.queue[:rest]
	b.bytes -= size
	for _, m := range batch {
		if m.flushNow {
			b.urgent--
		}
	}
	return batch
}

// sendBatch ships one cut batch as a single produce request through the
// producer's normal retry/backoff/resync path and fans the per-message
// offsets — or the batch's single error — out to the result channels.
func (b *partitionBatcher) sendBatch(batch []pendingMsg) {
	if len(batch) == 0 {
		return
	}
	values := make([][]byte, len(batch))
	hasKeys := false
	for i := range batch {
		values[i] = batch[i].value
		if batch[i].key != nil {
			hasKeys = true
		}
	}
	var opts *produceOpts
	if hasKeys {
		keys := make([][]byte, len(batch))
		for i := range batch {
			keys[i] = batch[i].key
		}
		opts = &produceOpts{keys: keys}
	}
	firstOffset, err := b.p.produceToPartitionOpts(b.topic, b.partition, values, opts)
	for i := range batch {
		if err != nil {
			batch[i].res <- ProduceResult{Err: err}
		} else {
			batch[i].res <- ProduceResult{Offset: firstOffset + int64(i)}
		}
		b.pending.Add(-1)
	}
}

// shutdown marks the batcher stopped and fails everything still queued.
// Called by the flusher on exit; the queue is normally empty by then because
// Close flushes before cancelling the context.
func (b *partitionBatcher) shutdown() {
	b.mu.Lock()
	b.stopped = true
	rest := b.queue
	b.queue, b.bytes, b.urgent = nil, 0, 0
	b.mu.Unlock()
	for _, m := range rest {
		m.res <- ProduceResult{Err: ErrProducerClosed}
		b.pending.Add(-1)
	}
}
