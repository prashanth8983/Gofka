package kafkabridge

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"
)

// batchFake is an in-memory backend that implements BOTH Backend and
// BatchBackend: it stores raw v2 batches exactly as the bridge hands them
// over (ProduceRawBatch patches the base offset under the log lock, per
// the BatchBackend contract) and serves them back verbatim. The
// per-record Backend methods are also implemented (Produce wraps a record
// into a fresh batch; Fetch decodes stored batches) so the fallback paths
// stay exercisable against the same storage.
type batchFake struct {
	mu      sync.Mutex
	port    int32
	logs    map[string]*rawLog
	discard bool // benchmark mode: assign offsets but drop the bytes

	produceRawCalls atomic.Int64
	fetchRawCalls   atomic.Int64
	produceCalls    atomic.Int64
}

type rawBatchEntry struct {
	bytes []byte
	base  int64
	count int32
}

type rawLog struct {
	batches []rawBatchEntry
	next    int64 // next offset to assign (= high watermark)
}

func newBatchFake() *batchFake {
	return &batchFake{logs: make(map[string]*rawLog)}
}

func (f *batchFake) ensureTopic(name string) { f.EnsureTopic(name) }

// ---- Backend ----

func (f *batchFake) BrokerInfo() (int32, string, int32) { return 1, "127.0.0.1", f.port }

func (f *batchFake) Topics() []TopicInfo {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []TopicInfo
	for name := range f.logs {
		out = append(out, TopicInfo{Name: name, Partitions: 1, LeaderID: 1})
	}
	return out
}

func (f *batchFake) EnsureTopic(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.logs[name]; !ok {
		f.logs[name] = &rawLog{}
	}
	return nil
}

func (f *batchFake) log(topic string, partition int32) *rawLog {
	if partition != 0 {
		return nil
	}
	return f.logs[topic]
}

func (f *batchFake) Produce(topic string, partition int32, key, value []byte) (int64, error) {
	f.produceCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	lg := f.log(topic, partition)
	if lg == nil {
		return 0, ErrUnknownTopicOrPartition
	}
	off := lg.next
	enc := encodeRecordBatch([]Record{{Offset: off, Key: key, Value: value}})
	if !f.discard {
		lg.batches = append(lg.batches, rawBatchEntry{bytes: enc, base: off, count: 1})
	}
	lg.next++
	return off, nil
}

func (f *batchFake) Fetch(topic string, partition int32, offset int64, maxBytes int32) ([]Record, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	lg := f.log(topic, partition)
	if lg == nil {
		return nil, 0, ErrUnknownTopicOrPartition
	}
	hw := lg.next
	if offset < 0 || offset > hw {
		return nil, hw, ErrOffsetOutOfRange
	}
	var out []Record
	var size int32
	for _, e := range lg.batches {
		if e.base+int64(e.count) <= offset {
			continue
		}
		decoded, err := decodeRecordBatches(e.bytes)
		if err != nil {
			return nil, hw, err
		}
		for _, db := range decoded {
			for _, r := range db.records {
				abs := db.baseOffset + r.offsetDelta
				if abs < offset {
					continue
				}
				out = append(out, Record{Offset: abs, Key: r.key, Value: r.value})
				size += int32(len(r.key)+len(r.value)) + 32
			}
		}
		if size >= maxBytes {
			break
		}
	}
	return out, hw, nil
}

func (f *batchFake) EarliestOffset(topic string, partition int32) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.log(topic, partition) == nil {
		return 0, ErrUnknownTopicOrPartition
	}
	return 0, nil
}

func (f *batchFake) LatestOffset(topic string, partition int32) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	lg := f.log(topic, partition)
	if lg == nil {
		return 0, ErrUnknownTopicOrPartition
	}
	return lg.next, nil
}

// ---- BatchBackend ----

// ProduceRawBatch follows the documented contract: under the log lock it
// assigns the next base offset, patches it into the (still unpatched)
// batch bytes, persists them verbatim, and advances by RecordCount.
func (f *batchFake) ProduceRawBatch(topic string, partition int32, batch RawBatch) (int64, error) {
	f.produceRawCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	lg := f.log(topic, partition)
	if lg == nil {
		return 0, ErrUnknownTopicOrPartition
	}
	base := lg.next
	PatchBaseOffset(batch.Bytes, base)
	if !f.discard {
		lg.batches = append(lg.batches, rawBatchEntry{bytes: batch.Bytes, base: base, count: batch.RecordCount})
	}
	lg.next += int64(batch.RecordCount)
	return base, nil
}

// FetchRawBatches returns stored batches verbatim: every batch overlapping
// [offset, hw), whole batches only, stopping before exceeding maxBytes but
// always including at least one.
func (f *batchFake) FetchRawBatches(topic string, partition int32, offset int64, maxBytes int32) ([][]byte, int64, error) {
	f.fetchRawCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	lg := f.log(topic, partition)
	if lg == nil {
		return nil, 0, ErrUnknownTopicOrPartition
	}
	hw := lg.next
	if offset < 0 || offset > hw {
		return nil, hw, ErrOffsetOutOfRange
	}
	var out [][]byte
	total := 0
	for _, e := range lg.batches {
		if e.base+int64(e.count) <= offset {
			continue // fully below the requested offset
		}
		if len(out) > 0 && total+len(e.bytes) > int(maxBytes) {
			break
		}
		out = append(out, e.bytes)
		total += len(e.bytes)
		if total >= int(maxBytes) {
			break
		}
	}
	return out, hw, nil
}

// startBatchBridge serves fb on a random port and returns the address.
func startBatchBridge(t *testing.T, fb *batchFake) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	fb.port = int32(ln.Addr().(*net.TCPAddr).Port)
	srv := NewServer(fb)
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return ln.Addr().String()
}

// testKgoBatchFastPath produces n records through a real kgo client in
// batches (async + linger so batches actually form), consumes them back
// and verifies exact offsets/keys/values — all over the zero-re-encode
// fast path, which is asserted via the fake's call counters.
func testKgoBatchFastPath(t *testing.T, topic string, n int, codec kgo.CompressionCodec) {
	fb := newBatchFake()
	fb.ensureTopic(topic)
	addr := startBatchBridge(t, fb)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(addr),
		kgo.MaxVersions(kversion.V2_3_0()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}),
		kgo.FetchMaxWait(500*time.Millisecond),
		kgo.ProducerBatchCompression(codec),
		kgo.ProducerLinger(2*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	t.Cleanup(cl.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	// Async produce: lets kgo build multi-record batches and keep several
	// requests in flight (exercising the pipelined transport).
	var wg sync.WaitGroup
	var firstErr atomic.Value
	wg.Add(n)
	for i := 0; i < n; i++ {
		var key []byte
		if i%5 != 0 {
			key = []byte(fmt.Sprintf("key-%d", i))
		}
		rec := &kgo.Record{Topic: topic, Key: key, Value: []byte(fmt.Sprintf("value-%d", i))}
		cl.Produce(ctx, rec, func(_ *kgo.Record, err error) {
			if err != nil {
				firstErr.CompareAndSwap(nil, err)
			}
			wg.Done()
		})
	}
	wg.Wait()
	if err, _ := firstErr.Load().(error); err != nil {
		t.Fatalf("produce: %v", err)
	}

	if fb.produceRawCalls.Load() == 0 {
		t.Fatal("ProduceRawBatch never called: fast path not taken")
	}
	if got := fb.produceCalls.Load(); got != 0 {
		t.Fatalf("per-record Produce called %d times despite BatchBackend", got)
	}
	if hw, _ := fb.LatestOffset(topic, 0); hw != int64(n) {
		t.Fatalf("high watermark %d after %d records", hw, n)
	}

	var got []*kgo.Record
	for len(got) < n {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			t.Fatalf("consumed %d/%d before timeout", len(got), n)
		}
		for _, fe := range fetches.Errors() {
			t.Fatalf("fetch error on %s/%d: %v", fe.Topic, fe.Partition, fe.Err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if r.Topic == topic && r.Partition == 0 {
				got = append(got, r)
			}
		})
	}
	if len(got) != n {
		t.Fatalf("consumed %d records, want %d", len(got), n)
	}
	for i, r := range got {
		if r.Offset != int64(i) {
			t.Fatalf("record %d: offset %d", i, r.Offset)
		}
		var wantKey []byte
		if i%5 != 0 {
			wantKey = []byte(fmt.Sprintf("key-%d", i))
		}
		if !bytes.Equal(r.Key, wantKey) || (r.Key == nil) != (wantKey == nil) {
			t.Fatalf("record %d: key %q (nil=%v), want %q (nil=%v)",
				i, r.Key, r.Key == nil, wantKey, wantKey == nil)
		}
		if want := fmt.Sprintf("value-%d", i); string(r.Value) != want {
			t.Fatalf("record %d: value %q, want %q", i, r.Value, want)
		}
	}
	if fb.fetchRawCalls.Load() == 0 {
		t.Fatal("FetchRawBatches never called: fetch fast path not taken")
	}
}

func TestKgoBatchBackendFastPath(t *testing.T) {
	testKgoBatchFastPath(t, "fastpath-plain", 10000, kgo.NoCompression())
}

func TestKgoBatchBackendFastPathGzip(t *testing.T) {
	testKgoBatchFastPath(t, "fastpath-gzip", 10000, kgo.GzipCompression())
}
