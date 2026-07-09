package main

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"

	gofkaclient "github.com/prashanth8983/gofka/pkg/client"
)

// baseOpts builds the common kgo options used by every mode.
func baseOpts(brokers, topic string, acks int, linger time.Duration, capVersions bool, gzipOn bool) []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers),
		kgo.DefaultProduceTopic(topic),
		kgo.ProducerLinger(linger),
		kgo.MaxBufferedRecords(50000),
		kgo.AllowAutoTopicCreation(),
	}
	switch acks {
	case 0:
		opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	case 1:
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	default:
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	}
	if capVersions {
		opts = append(opts, kgo.MaxVersions(kversion.V2_3_0()))
	}
	if gzipOn {
		opts = append(opts, kgo.ProducerBatchCompression(kgo.GzipCompression()))
	}
	return opts
}

// makeValue builds a payload; compressible = repeating text (≈10:1 gzip),
// otherwise pseudo-random-ish bytes.
func makeValue(size int, compressible bool) []byte {
	if compressible {
		return bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog 0123456789 "), size/56+1)[:size]
	}
	v := make([]byte, size)
	for i := range v {
		v[i] = byte(i % 251)
	}
	return v
}

// ensureTopic creates the topic with the requested partition count.
// Kafka: kadm CreateTopics. Gofka: the bridge has no CreateTopics admin API,
// so creation goes through the native protocol when -native-addr is given.
func ensureTopic(brokers, topic string, partitions int, capVersions bool, nativeAddr string) error {
	if partitions <= 1 {
		return nil // auto-create on first produce handles 1 partition
	}
	if nativeAddr != "" {
		cc := gofkaclient.NewClusterClient(nativeAddr, 10*time.Second)
		defer cc.Close()
		resp, err := cc.CreateTopic(topic, int32(partitions), 1)
		if err != nil {
			return err
		}
		if !resp.Success {
			return fmt.Errorf("create topic: %s", resp.Message)
		}
		return nil
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers))
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	_, err = adm.CreateTopics(context.Background(), int32(partitions), 1, nil, topic)
	return err
}

func pctOf(lat []time.Duration, p float64) time.Duration {
	if len(lat) == 0 {
		return 0
	}
	return lat[int(p*float64(len(lat)-1))]
}

// runLatency measures TRUE produce RTT: synchronous, one in flight.
func runLatency(label, brokers, topic string, msgs, size, acks int, capVersions bool) {
	cl, err := kgo.NewClient(baseOpts(brokers, topic, acks, 0, capVersions, false)...)
	if err != nil {
		fatal("client: %v", err)
	}
	defer cl.Close()

	ctx := context.Background()
	v := makeValue(size, false)
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		fatal("warmup: %v", err)
	}

	lat := make([]time.Duration, 0, msgs)
	for i := 0; i < msgs; i++ {
		s := time.Now()
		if err := cl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
			fatal("produce: %v", err)
		}
		lat = append(lat, time.Since(s))
	}
	sort.Slice(lat, func(a, b int) bool { return lat[a] < lat[b] })
	fmt.Printf("%-26s sync-RTT  p50=%-9s p99=%-9s p99.9=%-9s max=%-9s (%d msgs, %dB)\n",
		label, pctOf(lat, .5).Round(10*time.Microsecond), pctOf(lat, .99).Round(10*time.Microsecond),
		pctOf(lat, .999).Round(10*time.Microsecond), lat[len(lat)-1].Round(10*time.Microsecond), msgs, size)
}

// runFanout produces msgs once, then K consumers read the whole topic
// concurrently; reports aggregate consume throughput.
func runFanout(label, brokers, topic string, msgs, size, consumers int, capVersions bool) {
	pcl, err := kgo.NewClient(baseOpts(brokers, topic, 1, 5*time.Millisecond, capVersions, false)...)
	if err != nil {
		fatal("client: %v", err)
	}
	v := makeValue(size, false)
	ctx := context.Background()
	if err := pcl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		fatal("warmup: %v", err)
	}
	for i := 0; i < msgs; i++ {
		pcl.Produce(ctx, &kgo.Record{Value: v}, nil)
	}
	if err := pcl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	pcl.Close()

	var wg sync.WaitGroup
	start := time.Now()
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ccl, err := kgo.NewClient(
				kgo.SeedBrokers(brokers),
				kgo.MaxVersions(kversion.V2_3_0()),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}),
				kgo.FetchMaxBytes(4<<20),
			)
			if err != nil {
				fatal("consumer: %v", err)
			}
			defer ccl.Close()
			cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
			defer cancel()
			got := 0
			for got <= msgs { // +1 warmup record
				fetches := ccl.PollFetches(cctx)
				if errs := fetches.Errors(); len(errs) > 0 {
					fatal("consume: %v", errs[0].Err)
				}
				got += fetches.NumRecords()
			}
		}()
	}
	wg.Wait()
	dur := time.Since(start)
	total := float64(msgs*consumers) / dur.Seconds()
	fmt.Printf("%-26s fanout x%d aggregate consume: %9.0f msgs/s %8.1f MB/s\n",
		label, consumers, total, total*float64(size)/(1<<20))
}

// runMixed produces continuously while a consumer tails, for the given
// duration; reports sustained rates and produce ack p99 sampled mid-storm.
func runMixed(label, brokers, topic string, size int, dur time.Duration, capVersions bool) {
	pcl, err := kgo.NewClient(baseOpts(brokers, topic, 1, 5*time.Millisecond, capVersions, false)...)
	if err != nil {
		fatal("client: %v", err)
	}
	defer pcl.Close()
	ctx := context.Background()
	v := makeValue(size, false)
	if err := pcl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		fatal("warmup: %v", err)
	}

	ccl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers),
		kgo.MaxVersions(kversion.V2_3_0()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtEnd()}}),
		kgo.FetchMaxBytes(4<<20),
	)
	if err != nil {
		fatal("consumer: %v", err)
	}
	defer ccl.Close()

	var produced, consumed atomic.Int64
	var latMu sync.Mutex
	var lat []time.Duration
	stop := make(chan struct{})
	cctx, ccancel := context.WithCancel(ctx)
	defer ccancel()

	go func() { // consumer tail
		for {
			select {
			case <-stop:
				return
			default:
			}
			fetches := ccl.PollFetches(cctx)
			if cctx.Err() != nil {
				return
			}
			consumed.Add(int64(fetches.NumRecords()))
		}
	}()

	deadline := time.Now().Add(dur)
	n := 0
	for time.Now().Before(deadline) {
		n++
		sample := n%1000 == 0 // sample 0.1% of acks for latency
		var s time.Time
		if sample {
			s = time.Now()
		}
		pcl.Produce(ctx, &kgo.Record{Value: v}, func(_ *kgo.Record, err error) {
			if err == nil {
				produced.Add(1)
				if sample {
					latMu.Lock()
					lat = append(lat, time.Since(s))
					latMu.Unlock()
				}
			}
		})
	}
	if err := pcl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	elapsed := dur.Seconds()
	time.Sleep(500 * time.Millisecond) // let the tail catch up
	close(stop)
	ccancel()

	sort.Slice(lat, func(a, b int) bool { return lat[a] < lat[b] })
	p := float64(produced.Load()) / elapsed
	c := float64(consumed.Load()) / elapsed
	fmt.Printf("%-26s mixed %s: produce %9.0f msgs/s %7.1f MB/s | tail-consume %9.0f msgs/s | ack p50=%s p99=%s\n",
		label, dur, p, p*float64(size)/(1<<20), c,
		pctOf(lat, .5).Round(10*time.Microsecond), pctOf(lat, .99).Round(10*time.Microsecond))
}

// runPartitions produces across P partitions round-robin (kgo partitioner),
// reporting aggregate throughput.
func runPartitions(label, brokers, topic string, msgs, size, partitions int, capVersions bool, nativeAddr string) {
	if err := ensureTopic(brokers, topic, partitions, capVersions, nativeAddr); err != nil {
		fatal("ensure topic: %v", err)
	}
	opts := append(baseOpts(brokers, topic, 1, 5*time.Millisecond, capVersions, false),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		fatal("client: %v", err)
	}
	defer cl.Close()
	ctx := context.Background()
	v := makeValue(size, false)
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		fatal("warmup: %v", err)
	}
	start := time.Now()
	var failed atomic.Int64
	for i := 0; i < msgs; i++ {
		cl.Produce(ctx, &kgo.Record{Value: v}, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.Add(1)
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	durS := time.Since(start).Seconds()
	if f := failed.Load(); f > 0 {
		fatal("%d produces failed", f)
	}
	rate := float64(msgs) / durS
	fmt.Printf("%-26s %d-partition produce: %9.0f msgs/s %8.1f MB/s\n",
		label, partitions, rate, rate*float64(size)/(1<<20))
}

// runCompressed produces gzip-compressed compressible payloads.
func runCompressed(label, brokers, topic string, msgs, size int, capVersions bool) {
	cl, err := kgo.NewClient(baseOpts(brokers, topic, 1, 5*time.Millisecond, capVersions, true)...)
	if err != nil {
		fatal("client: %v", err)
	}
	defer cl.Close()
	ctx := context.Background()
	v := makeValue(size, true)
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		fatal("warmup: %v", err)
	}
	start := time.Now()
	for i := 0; i < msgs; i++ {
		cl.Produce(ctx, &kgo.Record{Value: v}, nil)
	}
	if err := cl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	durS := time.Since(start).Seconds()

	// consume back, verifying decompression end to end
	ccl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers), kgo.MaxVersions(kversion.V2_3_0()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(0)}}),
		kgo.FetchMaxBytes(4<<20),
	)
	if err != nil {
		fatal("consumer: %v", err)
	}
	defer ccl.Close()
	cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	got, bad := 0, 0
	cstart := time.Now()
	for got <= msgs {
		fetches := ccl.PollFetches(cctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			fatal("consume: %v", errs[0].Err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			got++
			if len(r.Value) != size {
				bad++
			}
		})
	}
	cdur := time.Since(cstart).Seconds()
	if bad > 0 {
		fatal("%d records corrupted", bad)
	}
	pr := float64(msgs) / durS
	cr := float64(got) / cdur
	fmt.Printf("%-26s gzip produce: %9.0f msgs/s (%.1f MB/s logical) | consume+verify: %9.0f msgs/s\n",
		label, pr, pr*float64(size)/(1<<20), cr)
}
