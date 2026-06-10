// Package bench holds end-to-end network benchmarks: real TCP, real broker,
// real clients. Run with:
//
//	go test ./test/bench/ -bench . -benchtime=5s -run XXX
package bench

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/pkg/broker"
	"github.com/prashanth8983/gofka/pkg/client"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"
)

func itoa(n int) string { return fmt.Sprintf("%d", n) }

// benchBroker starts a standalone broker with the Kafka bridge enabled.
func benchBroker(b *testing.B, port int) (*broker.Broker, string, string) {
	b.Helper()
	clientAddr := "127.0.0.1:" + itoa(port)
	kafkaAddr := "127.0.0.1:" + itoa(port+500)
	logDir := "/tmp/gofka/bench-e2e-logs-" + itoa(port)
	raftDir := "/tmp/gofka/bench-e2e-raft-" + itoa(port)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)
	b.Cleanup(func() {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	})

	br, err := broker.NewBrokerWithConfig(&broker.Config{
		NodeID:    "bench-e2e-" + itoa(port),
		Addr:      clientAddr,
		LogDir:    logDir,
		RaftAddr:  "127.0.0.1:" + itoa(port+10000),
		RaftDir:   raftDir,
		KafkaAddr: kafkaAddr,
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := br.Start(true, []string{"127.0.0.1:" + itoa(port+10000)}); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { br.Stop() })

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if br.Consensus().IsLeader() {
			return br, clientAddr, kafkaAddr
		}
		time.Sleep(50 * time.Millisecond)
	}
	b.Fatal("broker did not become leader")
	return nil, "", ""
}

func payload(size int) []byte {
	v := make([]byte, size)
	for i := range v {
		v[i] = byte(i % 251)
	}
	return v
}

// BenchmarkNativeProduceSerial: native Go client, one message per round trip
// (the client has no async batching) — this is mean produce LATENCY.
func BenchmarkNativeProduceSerial(b *testing.B) {
	br, addr, _ := benchBroker(b, 11200)
	if err := br.CreateTopic("bench", 1); err != nil {
		b.Fatal(err)
	}
	cc := client.NewClusterClient(addr, 10*time.Second)
	defer cc.Close()
	p := client.NewProducer(cc, &client.ProducerConfig{Acks: 1, Timeout: 10 * time.Second, Retries: 3})
	defer p.Close()

	v := payload(1024)
	if _, err := p.Produce("bench", v); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.Produce("bench", v); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkNativeProduceBatch100: native client's explicit 100-message batch
// API (one round trip per 100 messages).
func BenchmarkNativeProduceBatch100(b *testing.B) {
	br, addr, _ := benchBroker(b, 11210)
	if err := br.CreateTopic("bench", 1); err != nil {
		b.Fatal(err)
	}
	cc := client.NewClusterClient(addr, 10*time.Second)
	defer cc.Close()
	p := client.NewProducer(cc, &client.ProducerConfig{Acks: 1, Timeout: 10 * time.Second, Retries: 3})
	defer p.Close()

	v := payload(1024)
	batch := make([][]byte, 100)
	for i := range batch {
		batch[i] = v
	}
	if _, err := p.ProduceBatch("bench", batch); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(100 * 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ { // one op = 100 messages
		if _, err := p.ProduceBatch("bench", batch); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkNativeProduceParallel16: 16 goroutines, 8 partitions, each doing
// serial round trips — aggregate native-client throughput.
func BenchmarkNativeProduceParallel16(b *testing.B) {
	br, addr, _ := benchBroker(b, 11220)
	if err := br.CreateTopic("bench", 8); err != nil {
		b.Fatal(err)
	}
	cc := client.NewClusterClient(addr, 10*time.Second)
	defer cc.Close()
	p := client.NewProducer(cc, &client.ProducerConfig{Acks: 1, Timeout: 10 * time.Second, Retries: 3})
	defer p.Close()

	v := payload(1024)
	for i := int32(0); i < 8; i++ {
		if _, err := p.ProduceToPartition("bench", i, v); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(1024)
	b.SetParallelism(2) // 2 * GOMAXPROCS(8) = 16 goroutines
	var ctr int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		part := int32(atomic.AddInt64(&ctr, 1) % 8)
		for pb.Next() {
			if _, err := p.ProduceToPartition("bench", part, v); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// startDrainer consumes async produce results in the background (bounded by
// the channel's capacity, like the bridge benchmark's callback counter) so
// the producing loop never stalls. The returned channel reports the first
// produce error after close(resCh).
func startDrainer(resCh <-chan (<-chan client.ProduceResult)) <-chan error {
	done := make(chan error, 1)
	go func() {
		var firstErr error
		for c := range resCh {
			if r := <-c; r.Err != nil && firstErr == nil {
				firstErr = r.Err
			}
		}
		done <- firstErr
	}()
	return done
}

// BenchmarkNativeProduceAsync: native client with default async batching
// (5ms linger, 500-message batches) on ONE partition — b.N ProduceAsync
// calls with a background drainer bounding the outstanding results, then
// Flush, like the bridge benchmark.
func BenchmarkNativeProduceAsync(b *testing.B) {
	br, addr, _ := benchBroker(b, 11260)
	if err := br.CreateTopic("bench", 1); err != nil {
		b.Fatal(err)
	}
	cc := client.NewClusterClient(addr, 10*time.Second)
	defer cc.Close()
	p := client.NewProducer(cc, &client.ProducerConfig{
		Acks: 1, Timeout: 10 * time.Second, Retries: 3,
		BatchLinger: client.DefaultBatchLinger,
	})
	defer p.Close()

	v := payload(1024)
	if r := <-p.ProduceAsync("bench", nil, v); r.Err != nil {
		b.Fatal(r.Err)
	}
	b.SetBytes(1024)
	b.ResetTimer()
	resCh := make(chan (<-chan client.ProduceResult), 16384)
	done := startDrainer(resCh)
	for i := 0; i < b.N; i++ {
		resCh <- p.ProduceAsync("bench", nil, v)
	}
	close(resCh)
	if err := p.Flush(60 * time.Second); err != nil {
		b.Fatal(err)
	}
	if err := <-done; err != nil {
		b.Fatal(err)
	}
}

// BenchmarkNativeProduceAsyncParallel16: 16 goroutines feeding the async
// batcher across 8 partitions (round-robin), each with its own background
// drainer bounding outstanding results.
func BenchmarkNativeProduceAsyncParallel16(b *testing.B) {
	br, addr, _ := benchBroker(b, 11270)
	if err := br.CreateTopic("bench", 8); err != nil {
		b.Fatal(err)
	}
	cc := client.NewClusterClient(addr, 10*time.Second)
	defer cc.Close()
	p := client.NewProducer(cc, &client.ProducerConfig{
		Acks: 1, Timeout: 10 * time.Second, Retries: 3,
		BatchLinger: client.DefaultBatchLinger,
	})
	defer p.Close()

	v := payload(1024)
	for i := int32(0); i < 8; i++ {
		if _, err := p.ProduceToPartition("bench", i, v); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(1024)
	b.SetParallelism(2) // 2 * GOMAXPROCS(8) = 16 goroutines
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		resCh := make(chan (<-chan client.ProduceResult), 4096)
		done := startDrainer(resCh)
		for pb.Next() {
			resCh <- p.ProduceAsync("bench", nil, v)
		}
		close(resCh)
		if err := <-done; err != nil {
			b.Fatal(err)
		}
	})
	if err := p.Flush(60 * time.Second); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkNativeConsume: native consumer Poll throughput over 50k
// pre-loaded 1KB messages (single partition, long-poll disabled by data
// always being available).
func BenchmarkNativeConsume(b *testing.B) {
	br, addr, _ := benchBroker(b, 11230)
	if err := br.CreateTopic("bench", 1); err != nil {
		b.Fatal(err)
	}
	v := payload(1024)
	const n = 50000
	for i := 0; i < n; i++ {
		if _, err := br.ProduceMessageWithAcksToPartition("bench", 0, v, 1, 5000); err != nil {
			b.Fatal(err)
		}
	}

	cc := client.NewClusterClient(addr, 10*time.Second)
	defer cc.Close()
	c := client.NewConsumer(cc, &client.ConsumerConfig{
		GroupID: "bench-g", Topic: "bench", AutoCommit: false,
		Timeout: 10 * time.Second, PollTimeout: 50 * time.Millisecond,
	})
	defer c.Close()
	if err := c.Subscribe("bench"); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(1024)
	b.ResetTimer()
	got := 0
	for got < b.N {
		records, err := c.Poll()
		if err != nil {
			b.Fatal(err)
		}
		if len(records) == 0 {
			c.SetPartitionOffset(0, 0) // wrap around
			continue
		}
		got += len(records)
	}
}

// BenchmarkKafkaBridgeProduce: franz-go (batching, async) against the Kafka
// bridge — aggregate throughput with the client's default batching.
func BenchmarkKafkaBridgeProduce(b *testing.B) {
	br, _, kafkaAddr := benchBroker(b, 11240)
	if err := br.CreateTopic("bench", 1); err != nil {
		b.Fatal(err)
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaAddr),
		kgo.MaxVersions(kversion.V2_3_0()),
		kgo.DefaultProduceTopic("bench"),
	)
	if err != nil {
		b.Fatal(err)
	}
	defer cl.Close()

	v := payload(1024)
	ctx := context.Background()
	// Warm up + verify the path.
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(1024)
	b.ResetTimer()
	var pending atomic.Int64
	errs := make(chan error, 1)
	for i := 0; i < b.N; i++ {
		pending.Add(1)
		cl.Produce(ctx, &kgo.Record{Value: v}, func(_ *kgo.Record, err error) {
			if err != nil {
				select {
				case errs <- err:
				default:
				}
			}
			pending.Add(-1)
		})
	}
	if err := cl.Flush(ctx); err != nil {
		b.Fatal(err)
	}
	select {
	case err := <-errs:
		b.Fatal(err)
	default:
	}
}

// BenchmarkKafkaBridgeConsume: franz-go batched consumption from the bridge.
func BenchmarkKafkaBridgeConsume(b *testing.B) {
	br, _, kafkaAddr := benchBroker(b, 11250)
	if err := br.CreateTopic("bench", 1); err != nil {
		b.Fatal(err)
	}
	v := payload(1024)
	const n = 50000
	for i := 0; i < n; i++ {
		if _, err := br.ProduceMessageWithAcksToPartition("bench", 0, v, 1, 5000); err != nil {
			b.Fatal(err)
		}
	}

	// One benchmark op = consuming all n preloaded records with a fresh
	// client from offset 0.
	b.SetBytes(int64(n) * 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cl, err := kgo.NewClient(
			kgo.SeedBrokers(kafkaAddr),
			kgo.MaxVersions(kversion.V2_3_0()),
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
				"bench": {0: kgo.NewOffset().At(0)},
			}),
		)
		if err != nil {
			b.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		got := 0
		for got < n {
			fetches := cl.PollFetches(ctx)
			if errs := fetches.Errors(); len(errs) > 0 {
				cancel()
				cl.Close()
				b.Fatal(errs[0].Err)
			}
			got += fetches.NumRecords()
		}
		cancel()
		cl.Close()
	}
}
