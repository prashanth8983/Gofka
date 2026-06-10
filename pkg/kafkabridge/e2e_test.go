package kafkabridge_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/prashanth8983/gofka/pkg/kafkabridge"
)

// fakeBackend is the in-memory Backend used for the protocol e2e tests.
type fakeBackend struct {
	mu     sync.Mutex
	port   int32
	topics map[string][]kafkabridge.Record // partition 0 only
}

func newFakeBackend() *fakeBackend {
	return &fakeBackend{topics: make(map[string][]kafkabridge.Record)}
}

func (f *fakeBackend) BrokerInfo() (int32, string, int32) { return 1, "127.0.0.1", f.port }

func (f *fakeBackend) Topics() []kafkabridge.TopicInfo {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []kafkabridge.TopicInfo
	for name := range f.topics {
		out = append(out, kafkabridge.TopicInfo{Name: name, Partitions: 1, LeaderID: 1})
	}
	return out
}

func (f *fakeBackend) EnsureTopic(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.topics[name]; !ok {
		f.topics[name] = nil
	}
	return nil
}

func (f *fakeBackend) Produce(topic string, partition int32, key, value []byte) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	recs, ok := f.topics[topic]
	if !ok || partition != 0 {
		return 0, kafkabridge.ErrUnknownTopicOrPartition
	}
	off := int64(len(recs))
	f.topics[topic] = append(recs, kafkabridge.Record{Offset: off, Key: key, Value: value})
	return off, nil
}

func (f *fakeBackend) Fetch(topic string, partition int32, offset int64, maxBytes int32) ([]kafkabridge.Record, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	recs, ok := f.topics[topic]
	if !ok || partition != 0 {
		return nil, 0, kafkabridge.ErrUnknownTopicOrPartition
	}
	hw := int64(len(recs))
	if offset < 0 || offset > hw {
		return nil, hw, kafkabridge.ErrOffsetOutOfRange
	}
	var out []kafkabridge.Record
	var size int32
	for _, r := range recs[offset:] {
		out = append(out, r)
		size += int32(len(r.Key)+len(r.Value)) + 32
		if size >= maxBytes {
			break
		}
	}
	return out, hw, nil
}

func (f *fakeBackend) EarliestOffset(topic string, partition int32) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.topics[topic]; !ok || partition != 0 {
		return 0, kafkabridge.ErrUnknownTopicOrPartition
	}
	return 0, nil
}

func (f *fakeBackend) LatestOffset(topic string, partition int32) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	recs, ok := f.topics[topic]
	if !ok || partition != 0 {
		return 0, kafkabridge.ErrUnknownTopicOrPartition
	}
	return int64(len(recs)), nil
}

// startBridge serves backend on a random port, reports that port through
// setPort (so Metadata advertises the right address) and returns the addr.
func startBridge(t *testing.T, backend kafkabridge.Backend, setPort func(int32)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	setPort(int32(ln.Addr().(*net.TCPAddr).Port))
	srv := kafkabridge.NewServer(backend)
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return ln.Addr().String()
}

// kgoClient builds a franz-go client speaking only the bridge's capped,
// non-flexible protocol surface.
func kgoClient(t *testing.T, addr, topic string, extra ...kgo.Opt) *kgo.Client {
	t.Helper()
	opts := []kgo.Opt{
		kgo.SeedBrokers(addr),
		kgo.MaxVersions(kversion.V2_3_0()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {0: kgo.NewOffset().At(0)},
		}),
		kgo.FetchMaxWait(500 * time.Millisecond),
	}
	opts = append(opts, extra...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	return cl
}

type expectedRecord struct {
	key   []byte
	value []byte
}

// produceRecords synchronously produces n records (every 5th with a nil
// key) and returns the expected key/value per offset.
func produceRecords(t *testing.T, cl *kgo.Client, topic string, n int) []expectedRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	expected := make([]expectedRecord, 0, n)
	for i := 0; i < n; i++ {
		var key []byte
		if i%5 != 0 {
			key = []byte(fmt.Sprintf("key-%d", i))
		}
		value := []byte(fmt.Sprintf("value-%d", i))
		res := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: key, Value: value})
		rec, err := res.First()
		if err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
		if rec.Offset != int64(i) {
			t.Fatalf("produce %d: got offset %d", i, rec.Offset)
		}
		if rec.Partition != 0 {
			t.Fatalf("produce %d: got partition %d", i, rec.Partition)
		}
		expected = append(expected, expectedRecord{key: key, value: value})
	}
	return expected
}

// consumeAndVerify polls until n records arrive and asserts the exact
// offsets, keys and values.
func consumeAndVerify(t *testing.T, cl *kgo.Client, topic string, expected []expectedRecord) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	var got []*kgo.Record
	for len(got) < len(expected) {
		fetches := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			t.Fatalf("consumed %d/%d before timeout", len(got), len(expected))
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
	if len(got) != len(expected) {
		t.Fatalf("consumed %d records, want %d", len(got), len(expected))
	}
	for i, r := range got {
		want := expected[i]
		if r.Offset != int64(i) {
			t.Errorf("record %d: offset %d", i, r.Offset)
		}
		if !bytes.Equal(r.Key, want.key) || (r.Key == nil) != (want.key == nil) {
			t.Errorf("record %d: key %q (nil=%v), want %q (nil=%v)",
				i, r.Key, r.Key == nil, want.key, want.key == nil)
		}
		if !bytes.Equal(r.Value, want.value) {
			t.Errorf("record %d: value %q, want %q", i, r.Value, want.value)
		}
	}
}

// verifyListOffsets issues a real ListOffsets request through the client
// (kcat-style sanity) and checks earliest/latest.
func verifyListOffsets(t *testing.T, cl *kgo.Client, topic string, wantEarliest, wantLatest int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, tc := range []struct {
		ts   int64
		want int64
		name string
	}{{-2, wantEarliest, "earliest"}, {-1, wantLatest, "latest"}} {
		req := kmsg.NewPtrListOffsetsRequest()
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = topic
		rp := kmsg.NewListOffsetsRequestTopicPartition()
		rp.Partition = 0
		rp.Timestamp = tc.ts
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)

		resp, err := req.RequestWith(ctx, cl)
		if err != nil {
			t.Fatalf("ListOffsets(%s): %v", tc.name, err)
		}
		if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
			t.Fatalf("ListOffsets(%s): bad shape", tc.name)
		}
		p := resp.Topics[0].Partitions[0]
		if p.ErrorCode != 0 {
			t.Fatalf("ListOffsets(%s): error code %d", tc.name, p.ErrorCode)
		}
		if p.Offset != tc.want {
			t.Errorf("ListOffsets(%s) = %d, want %d", tc.name, p.Offset, tc.want)
		}
	}
}

func TestKgoFakeBackendRoundTrip(t *testing.T) {
	const topic = "bridge-e2e"
	backend := newFakeBackend()
	if err := backend.EnsureTopic(topic); err != nil {
		t.Fatal(err)
	}
	addr := startBridge(t, backend, func(p int32) { backend.port = p })

	cl := kgoClient(t, addr, topic, kgo.ProducerBatchCompression(kgo.NoCompression()))
	expected := produceRecords(t, cl, topic, 50)
	consumeAndVerify(t, cl, topic, expected)
	verifyListOffsets(t, cl, topic, 0, 50)
}

func TestKgoFakeBackendGzip(t *testing.T) {
	const topic = "bridge-e2e-gzip"
	backend := newFakeBackend()
	if err := backend.EnsureTopic(topic); err != nil {
		t.Fatal(err)
	}
	addr := startBridge(t, backend, func(p int32) { backend.port = p })

	cl := kgoClient(t, addr, topic, kgo.ProducerBatchCompression(kgo.GzipCompression()))
	expected := produceRecords(t, cl, topic, 20)
	consumeAndVerify(t, cl, topic, expected)
	verifyListOffsets(t, cl, topic, 0, 20)
}
