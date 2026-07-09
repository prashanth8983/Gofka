// gofka-loadgen is a Kafka-protocol load generator used to benchmark Gofka
// (via its Kafka bridge) and Apache Kafka with an identical client and
// workload. It produces N records of a given size, reporting throughput and
// ack-latency percentiles, then consumes them back.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"
)

func main() {
	var (
		brokers   = flag.String("brokers", "localhost:9092", "bootstrap broker")
		topic     = flag.String("topic", "loadgen", "topic")
		msgs      = flag.Int("msgs", 200000, "messages to produce")
		size      = flag.Int("size", 1024, "message size in bytes")
		acks      = flag.Int("acks", 1, "0, 1, or -1")
		linger    = flag.Duration("linger", 5*time.Millisecond, "producer linger")
		maxVer    = flag.Bool("cap-versions", false, "cap API versions to 2.3 (required for Gofka's bridge)")
		doConsume = flag.Bool("consume", true, "consume the records back after producing")
		label     = flag.String("label", "", "label for the report line")
		mode      = flag.String("mode", "throughput", "throughput|latency|fanout|mixed|partitions|compressed|rate|backlog|burst|soak")
		consumers = flag.Int("consumers", 3, "fan-out consumer count (mode=fanout)")
		duration  = flag.Duration("duration", 30*time.Second, "run length (mode=mixed|rate|soak)")
		parts     = flag.Int("partitions", 16, "partition count (mode=partitions)")
		native    = flag.String("native-addr", "", "Gofka native address for multi-partition topic creation")

		target      = flag.Int("target", 100000, "target msgs/s for open-loop pacing (mode=rate|soak)")
		consumeRate = flag.Bool("consume-rate", false, "tail a consumer during the run and report consume rate (mode=rate)")
		e2e         = flag.Bool("e2e", false, "stamp the schedule time into the first 8 value bytes; consumer reports end-to-end latency (mode=rate, requires -consume-rate and -size>=8)")
		dropCaches  = flag.Bool("drop-caches", false, "drop the OS page cache between produce and catch-up read (Linux + root/privileged only; skipped with a warning elsewhere) (mode=backlog)")
		burstOn     = flag.Duration("burst-on", 5*time.Second, "burst (max-rate) phase length (mode=burst)")
		burstOff    = flag.Duration("burst-off", 5*time.Second, "idle phase length between bursts (mode=burst)")
		cycles      = flag.Int("cycles", 3, "number of burst cycles (mode=burst)")
		interval    = flag.Duration("interval", 30*time.Second, "per-interval reporting period (mode=soak)")
	)
	flag.Parse()

	switch *mode {
	case "rate":
		runRate(*label, *brokers, *topic, *target, *duration, *size, *acks, *maxVer, *consumeRate, *e2e)
		return
	case "backlog":
		runBacklog(*label, *brokers, *topic, *msgs, *size, *maxVer, *dropCaches)
		return
	case "burst":
		runBurst(*label, *brokers, *topic, *size, *burstOn, *burstOff, *cycles, *acks, *maxVer)
		return
	case "soak":
		runSoak(*label, *brokers, *topic, *target, *size, *duration, *interval, *acks, *maxVer)
		return
	case "latency":
		runLatency(*label, *brokers, *topic, *msgs, *size, *acks, *maxVer)
		return
	case "fanout":
		runFanout(*label, *brokers, *topic, *msgs, *size, *consumers, *maxVer)
		return
	case "mixed":
		runMixed(*label, *brokers, *topic, *size, *duration, *maxVer)
		return
	case "partitions":
		runPartitions(*label, *brokers, *topic, *msgs, *size, *parts, *maxVer, *native)
		return
	case "compressed":
		runCompressed(*label, *brokers, *topic, *msgs, *size, *maxVer)
		return
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(*brokers),
		kgo.DefaultProduceTopic(*topic),
		kgo.ProducerLinger(*linger),
		kgo.MaxBufferedRecords(50000),
		kgo.AllowAutoTopicCreation(),
	}
	switch *acks {
	case 0:
		opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	case 1:
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	default:
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	}
	if *maxVer {
		opts = append(opts, kgo.MaxVersions(kversion.V2_3_0()))
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		fatal("client: %v", err)
	}
	defer cl.Close()

	ctx := context.Background()
	value := make([]byte, *size)
	for i := range value {
		value[i] = byte(i % 251)
	}

	// Ensure topic exists / warm the path.
	if err := cl.ProduceSync(ctx, &kgo.Record{Value: value}).FirstErr(); err != nil {
		fatal("warmup produce: %v", err)
	}

	// ---- Produce phase ----
	latencies := make([]time.Duration, *msgs)
	var wg sync.WaitGroup
	var produceErr error
	var errOnce sync.Once

	start := time.Now()
	for i := 0; i < *msgs; i++ {
		wg.Add(1)
		sent := time.Now()
		idx := i
		cl.Produce(ctx, &kgo.Record{Value: value}, func(_ *kgo.Record, err error) {
			latencies[idx] = time.Since(sent)
			if err != nil {
				errOnce.Do(func() { produceErr = err })
			}
			wg.Done()
		})
	}
	if err := cl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	wg.Wait()
	produceDur := time.Since(start)
	if produceErr != nil {
		fatal("produce: %v", produceErr)
	}

	sort.Slice(latencies, func(a, b int) bool { return latencies[a] < latencies[b] })
	pct := func(p float64) time.Duration {
		i := int(p * float64(len(latencies)-1))
		return latencies[i]
	}
	pMsgs := float64(*msgs) / produceDur.Seconds()
	pMB := pMsgs * float64(*size) / (1 << 20)

	// ---- Consume phase ----
	var cMsgs, cMB float64
	if *doConsume {
		ccl, err := kgo.NewClient(
			kgo.SeedBrokers(*brokers),
			kgo.MaxVersions(kversion.V2_3_0()),
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
				*topic: {0: kgo.NewOffset().At(0)},
			}),
			kgo.FetchMaxBytes(4<<20),
		)
		if err != nil {
			fatal("consumer client: %v", err)
		}
		defer ccl.Close()

		want := *msgs
		got := 0
		cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		cstart := time.Now()
		for got < want {
			fetches := ccl.PollFetches(cctx)
			if errs := fetches.Errors(); len(errs) > 0 {
				fatal("consume: %v", errs[0].Err)
			}
			got += fetches.NumRecords()
		}
		cdur := time.Since(cstart)
		cMsgs = float64(got) / cdur.Seconds()
		cMB = cMsgs * float64(*size) / (1 << 20)
	}

	fmt.Printf("%-22s produce: %9.0f msgs/s %8.1f MB/s   ack-lat p50=%-8s p99=%-8s p99.9=%-8s",
		*label, pMsgs, pMB, pct(0.50).Round(10*time.Microsecond), pct(0.99).Round(10*time.Microsecond), pct(0.999).Round(10*time.Microsecond))
	if *doConsume {
		fmt.Printf("   consume: %9.0f msgs/s %8.1f MB/s", cMsgs, cMB)
	}
	fmt.Println()
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "loadgen: "+format+"\n", args...)
	os.Exit(1)
}
