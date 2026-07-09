package main

// Performance-matrix modes: rate (fixed-rate latency-under-load, the
// OMB-standard cell), backlog (cold/catch-up read), burst (backpressure +
// recovery), soak (long steady-state with interval reporting).
//
// Coordinated-omission correctness: in rate and soak modes the producer is
// OPEN-LOOP — sends are scheduled on a fixed timeline regardless of whether
// previous sends completed, and every latency is measured from the SCHEDULED
// send time (latency = ackTime.Sub(scheduledTime)). A slow broker therefore
// inflates the recorded latencies instead of silently slowing the load
// generator down, which is what makes these percentiles quotable.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os/exec"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"
)

// scheduledAt returns the open-loop scheduled send time of the i-th record
// for a fixed target rate, computed exactly (no accumulated rounding).
func scheduledAt(start time.Time, i, targetPerSec int) time.Time {
	return start.Add(time.Duration(int64(i) * int64(time.Second) / int64(targetPerSec)))
}

// newTailConsumer builds a consumer positioned at the current end of the
// topic's partition 0 (the only partition every mode but partitions uses).
func newTailConsumer(brokers, topic string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers),
		kgo.MaxVersions(kversion.V2_3_0()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtEnd()}}),
		kgo.FetchMaxBytes(4<<20),
	)
}

// runRate is the fixed-rate latency-under-load mode. Open-loop pacing: a
// schedule derived from -target issues produces whether or not earlier ones
// completed; latency is measured from the scheduled time. If the client
// buffer fills (kgo.ErrMaxBuffered) the record is dropped and counted as a
// backpressure event, and scheduling continues — the timeline never stalls.
func runRate(label, brokers, topic string, target int, dur time.Duration, size, acks int, capVersions, consumeRate, e2e bool) {
	if target <= 0 {
		fatal("rate mode requires -target > 0")
	}
	if e2e && size < 8 {
		fatal("-e2e requires -size >= 8 (timestamp occupies the first 8 bytes)")
	}
	if e2e && !consumeRate {
		fatal("-e2e requires -consume-rate (a consumer must read the timestamps back)")
	}

	opts := append(baseOpts(brokers, topic, acks, time.Millisecond, capVersions, false),
		kgo.MaxBufferedRecords(1<<20)) // generous: the schedule must not block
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

	// Optional tailing consumer for consume rate + end-to-end latency.
	var consumed atomic.Int64
	var e2eMu sync.Mutex
	var e2eLat []time.Duration
	var consumerDone chan struct{}
	cctx, ccancel := context.WithCancel(ctx)
	defer ccancel()
	if consumeRate {
		ccl, err := newTailConsumer(brokers, topic)
		if err != nil {
			fatal("consumer: %v", err)
		}
		defer ccl.Close()
		consumerDone = make(chan struct{})
		go func() {
			defer close(consumerDone)
			for {
				fetches := ccl.PollFetches(cctx)
				if cctx.Err() != nil {
					return
				}
				now := time.Now()
				fetches.EachRecord(func(r *kgo.Record) {
					consumed.Add(1)
					if e2e && len(r.Value) >= 8 {
						ns := int64(binary.BigEndian.Uint64(r.Value[:8]))
						e2eMu.Lock()
						e2eLat = append(e2eLat, now.Sub(time.Unix(0, ns)))
						e2eMu.Unlock()
					}
				})
			}
		}()
	}

	total := int(float64(target) * dur.Seconds())
	lat := make([]time.Duration, total) // pre-sized; slot i = schedule slot i
	var wg sync.WaitGroup
	var backpressured atomic.Int64
	var produceErr error
	var errOnce sync.Once

	start := time.Now()
	for i := 0; i < total; i++ {
		sched := scheduledAt(start, i, target)
		if d := time.Until(sched); d > 100*time.Microsecond {
			time.Sleep(d)
		}
		idx, schedAt := i, sched
		val := v
		if e2e {
			val = make([]byte, size)
			copy(val, v)
			binary.BigEndian.PutUint64(val[:8], uint64(schedAt.UnixNano()))
		}
		wg.Add(1)
		cl.TryProduce(ctx, &kgo.Record{Value: val}, func(_ *kgo.Record, err error) {
			defer wg.Done()
			switch {
			case err == nil:
				// Coordinated-omission-correct: from the SCHEDULED time.
				lat[idx] = time.Since(schedAt)
			case errors.Is(err, kgo.ErrMaxBuffered):
				backpressured.Add(1) // dropped; the schedule keeps going
			default:
				errOnce.Do(func() { produceErr = err })
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if produceErr != nil {
		fatal("produce: %v", produceErr)
	}

	acked := make([]time.Duration, 0, total)
	for _, d := range lat {
		if d > 0 {
			acked = append(acked, d)
		}
	}
	sort.Slice(acked, func(a, b int) bool { return acked[a] < acked[b] })
	achieved := float64(len(acked)) / elapsed.Seconds()
	drops := backpressured.Load()

	fmt.Printf("%-26s rate target=%d msgs/s × %s (%dB, acks=%d): achieved %9.0f msgs/s | sched→ack p50=%-8s p90=%-8s p99=%-8s p99.9=%-8s max=%-8s | drops=%d\n",
		label, target, dur, size, acks, achieved,
		pctOf(acked, .50).Round(10*time.Microsecond), pctOf(acked, .90).Round(10*time.Microsecond),
		pctOf(acked, .99).Round(10*time.Microsecond), pctOf(acked, .999).Round(10*time.Microsecond),
		acked[len(acked)-1].Round(10*time.Microsecond), drops)
	if achieved < 0.98*float64(target) {
		fmt.Printf("%-26s WARNING: SATURATED — achieved only %.1f%% of target; latencies above are not a valid under-load measurement at this rate\n",
			label, 100*achieved/float64(target))
	}

	if consumeRate {
		time.Sleep(time.Second) // let the tail drain
		ccancel()
		<-consumerDone
		crate := float64(consumed.Load()) / elapsed.Seconds()
		fmt.Printf("%-26s rate tail-consume: %9.0f msgs/s", label, crate)
		if e2e {
			e2eMu.Lock()
			el := e2eLat
			e2eMu.Unlock()
			sort.Slice(el, func(a, b int) bool { return el[a] < el[b] })
			if len(el) > 0 {
				fmt.Printf(" | e2e sched→receive p50=%-8s p90=%-8s p99=%-8s p99.9=%-8s max=%-8s",
					pctOf(el, .50).Round(10*time.Microsecond), pctOf(el, .90).Round(10*time.Microsecond),
					pctOf(el, .99).Round(10*time.Microsecond), pctOf(el, .999).Round(10*time.Microsecond),
					el[len(el)-1].Round(10*time.Microsecond))
			}
		}
		fmt.Println()
	}
}

// runBacklog measures cold/catch-up read: produce a backlog, optionally drop
// the OS page cache, then a fresh consumer reads the full backlog from 0.
func runBacklog(label, brokers, topic string, msgs, size int, capVersions, dropCaches bool) {
	// Phase 1: build the backlog.
	pcl, err := kgo.NewClient(baseOpts(brokers, topic, 1, 5*time.Millisecond, capVersions, false)...)
	if err != nil {
		fatal("client: %v", err)
	}
	ctx := context.Background()
	v := makeValue(size, false)
	if err := pcl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		fatal("warmup: %v", err)
	}
	pstart := time.Now()
	var failed atomic.Int64
	for i := 0; i < msgs; i++ {
		pcl.Produce(ctx, &kgo.Record{Value: v}, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.Add(1)
			}
		})
	}
	if err := pcl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	pcl.Close()
	if f := failed.Load(); f > 0 {
		fatal("%d backlog produces failed", f)
	}
	pdur := time.Since(pstart)

	// Phase 2: optionally drop the page cache so the read is truly cold.
	cacheState := "warm (page cache NOT dropped)"
	if dropCaches {
		if runtime.GOOS != "linux" {
			fmt.Printf("%-26s WARNING: -drop-caches skipped: only supported on Linux (running on %s); read is WARM-cache\n", label, runtime.GOOS)
		} else if out, err := exec.Command("sh", "-c", "sync && echo 3 > /proc/sys/vm/drop_caches").CombinedOutput(); err != nil {
			fmt.Printf("%-26s WARNING: -drop-caches failed (%v: %s); read is WARM-cache (needs root / privileged container)\n", label, err, out)
		} else {
			cacheState = "COLD (page cache dropped)"
			time.Sleep(500 * time.Millisecond)
		}
	}

	// Phase 3: fresh consumer reads the full backlog from offset 0.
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
	want := msgs + 1 // +1 warmup record
	got := 0
	cctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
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
	crate := float64(got) / cdur.Seconds()
	fmt.Printf("%-26s backlog catch-up: %d msgs (%dB) read in %s → %9.0f msgs/s %8.1f MB/s | cache: %s | (backlog built in %s)\n",
		label, got, size, cdur.Round(time.Millisecond), crate, crate*float64(size)/(1<<20), cacheState, pdur.Round(time.Millisecond))
}

// runBurst alternates max-rate bursts with idle periods and measures how the
// broker absorbs and recovers from each burst. Recovery time = how long after
// BURST START until probe ack p50 (rolling 5-probe median) drops back under
// 2× the unloaded baseline p50 measured at startup.
func runBurst(label, brokers, topic string, size int, on, off time.Duration, cycles, acks int, capVersions bool) {
	burstOpts := append(baseOpts(brokers, topic, acks, 5*time.Millisecond, capVersions, false),
		kgo.MaxBufferedRecords(1<<20))
	bcl, err := kgo.NewClient(burstOpts...)
	if err != nil {
		fatal("burst client: %v", err)
	}
	defer bcl.Close()
	// Separate zero-linger probe client so probes measure the broker, not
	// the burst client's queue.
	probe, err := kgo.NewClient(baseOpts(brokers, topic, acks, 0, capVersions, false)...)
	if err != nil {
		fatal("probe client: %v", err)
	}
	defer probe.Close()

	ctx := context.Background()
	v := makeValue(size, false)
	if err := bcl.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		fatal("warmup: %v", err)
	}
	if err := probe.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
		fatal("probe warmup: %v", err)
	}

	// Unloaded baseline p50 from 50 sync probes at the SAME cadence the
	// recovery probes use (25ms apart) — back-to-back probes ride a hotter
	// path and would yield an unreachably low recovery threshold.
	base := make([]time.Duration, 0, 50)
	for i := 0; i < 50; i++ {
		s := time.Now()
		if err := probe.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
			fatal("baseline probe: %v", err)
		}
		base = append(base, time.Since(s))
		time.Sleep(25 * time.Millisecond)
	}
	sort.Slice(base, func(a, b int) bool { return base[a] < base[b] })
	baseline := pctOf(base, .50)
	fmt.Printf("%-26s burst baseline (unloaded sync p50): %s; recovery threshold <%s\n",
		label, baseline.Round(10*time.Microsecond), (2 * baseline).Round(10*time.Microsecond))

	var produceErrs atomic.Int64
	for c := 1; c <= cycles; c++ {
		var latMu sync.Mutex
		var blat []time.Duration
		burstStart := time.Now()
		deadline := burstStart.Add(on)
		n := 0
		for time.Now().Before(deadline) {
			n++
			sample := n%10 == 0
			var s time.Time
			if sample {
				s = time.Now()
			}
			bcl.Produce(ctx, &kgo.Record{Value: v}, func(_ *kgo.Record, err error) {
				if err != nil {
					produceErrs.Add(1)
					return
				}
				if sample {
					latMu.Lock()
					blat = append(blat, time.Since(s))
					latMu.Unlock()
				}
			})
		}
		burstDur := time.Since(burstStart)

		// Idle window: probe until ack p50 recovers (queue keeps draining).
		offDeadline := burstStart.Add(on + off)
		recovered := time.Duration(-1)
		window := make([]time.Duration, 0, 5)
		for time.Now().Before(offDeadline) {
			s := time.Now()
			if err := probe.ProduceSync(ctx, &kgo.Record{Value: v}).FirstErr(); err != nil {
				fatal("recovery probe: %v", err)
			}
			window = append(window, time.Since(s))
			if len(window) > 5 {
				window = window[1:]
			}
			if len(window) == 5 {
				ws := append([]time.Duration(nil), window...)
				sort.Slice(ws, func(a, b int) bool { return ws[a] < ws[b] })
				if ws[2] < 2*baseline {
					recovered = time.Since(burstStart)
					break
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		if rem := time.Until(offDeadline); rem > 0 {
			time.Sleep(rem) // keep the cycle cadence
		}

		latMu.Lock()
		sort.Slice(blat, func(a, b int) bool { return blat[a] < blat[b] })
		p99 := pctOf(blat, .99)
		latMu.Unlock()
		rate := float64(n) / burstDur.Seconds()
		rec := "NOT within off-window"
		if recovered >= 0 {
			rec = recovered.Round(time.Millisecond).String() + " after burst start"
		}
		fmt.Printf("%-26s burst cycle %d/%d (%s on / %s off): %9.0f msgs/s %7.1f MB/s | ack p99 during burst=%-9s | recovery to <2× baseline: %s\n",
			label, c, cycles, on, off, rate, rate*float64(size)/(1<<20), p99.Round(10*time.Microsecond), rec)
	}
	if err := bcl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	if e := produceErrs.Load(); e > 0 {
		fatal("%d burst produces failed", e)
	}
}

type soakInterval struct {
	thr float64
	p99 time.Duration
	lag int64
}

// runSoak holds a fixed -target rate for -duration (open-loop pacing, same
// coordinated-omission-correct measurement as rate mode) and reports
// per-interval throughput / p99 / consumer lag so degradation is visible.
func runSoak(label, brokers, topic string, target, size int, dur, interval time.Duration, acks int, capVersions bool) {
	if target <= 0 {
		fatal("soak mode requires -target > 0")
	}
	opts := append(baseOpts(brokers, topic, acks, time.Millisecond, capVersions, false),
		kgo.MaxBufferedRecords(1<<20))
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

	ccl, err := newTailConsumer(brokers, topic)
	if err != nil {
		fatal("consumer: %v", err)
	}
	defer ccl.Close()
	var consumed atomic.Int64
	cctx, ccancel := context.WithCancel(ctx)
	defer ccancel()
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for {
			fetches := ccl.PollFetches(cctx)
			if cctx.Err() != nil {
				return
			}
			consumed.Add(int64(fetches.NumRecords()))
		}
	}()

	sampleEvery := 1
	if target > 250000 {
		sampleEvery = 8
	}
	var acked, backpressured atomic.Int64
	var bucketMu sync.Mutex
	bucket := make([]time.Duration, 0, target/sampleEvery*int(interval.Seconds())+1024)
	var produceErr error
	var errOnce sync.Once
	var wg sync.WaitGroup

	var intervals []soakInterval
	stopReporter := make(chan struct{})
	reporterDone := make(chan struct{})
	go func() {
		defer close(reporterDone)
		tick := time.NewTicker(interval)
		defer tick.Stop()
		lastAcked := int64(0)
		i := 0
		for {
			select {
			case <-stopReporter:
				return
			case <-tick.C:
			}
			i++
			bucketMu.Lock()
			b := bucket
			bucket = make([]time.Duration, 0, cap(b))
			bucketMu.Unlock()
			sort.Slice(b, func(x, y int) bool { return b[x] < b[y] })
			a := acked.Load()
			thr := float64(a-lastAcked) / interval.Seconds()
			lastAcked = a
			lag := a - consumed.Load()
			if lag < 0 {
				lag = 0
			}
			p99 := pctOf(b, .99)
			intervals = append(intervals, soakInterval{thr: thr, p99: p99, lag: lag})
			fmt.Printf("%-26s soak [%3dm%02ds] %9.0f msgs/s | sched→ack p99=%-9s | consumer lag=%d | drops=%d\n",
				label, i*int(interval.Seconds())/60, i*int(interval.Seconds())%60,
				thr, p99.Round(10*time.Microsecond), lag, backpressured.Load())
		}
	}()

	total := int(float64(target) * dur.Seconds())
	start := time.Now()
	for i := 0; i < total; i++ {
		sched := scheduledAt(start, i, target)
		if d := time.Until(sched); d > 100*time.Microsecond {
			time.Sleep(d)
		}
		schedAt := sched
		sample := i%sampleEvery == 0
		wg.Add(1)
		cl.TryProduce(ctx, &kgo.Record{Value: v}, func(_ *kgo.Record, err error) {
			defer wg.Done()
			switch {
			case err == nil:
				acked.Add(1)
				if sample {
					d := time.Since(schedAt)
					bucketMu.Lock()
					bucket = append(bucket, d)
					bucketMu.Unlock()
				}
			case errors.Is(err, kgo.ErrMaxBuffered):
				backpressured.Add(1)
			default:
				errOnce.Do(func() { produceErr = err })
			}
		})
	}
	if err := cl.Flush(ctx); err != nil {
		fatal("flush: %v", err)
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(stopReporter)
	<-reporterDone
	time.Sleep(500 * time.Millisecond) // let the tail drain
	ccancel()
	<-consumerDone
	if produceErr != nil {
		fatal("produce: %v", produceErr)
	}

	achieved := float64(acked.Load()) / elapsed.Seconds()
	if len(intervals) == 0 {
		fmt.Printf("%-26s soak summary: %s shorter than one interval (%s); achieved %9.0f msgs/s overall (target %d)\n",
			label, dur, interval, achieved, target)
		return
	}
	minThr, maxThr := intervals[0].thr, intervals[0].thr
	for _, iv := range intervals[1:] {
		if iv.thr < minThr {
			minThr = iv.thr
		}
		if iv.thr > maxThr {
			maxThr = iv.thr
		}
	}
	firstP99, lastP99 := intervals[0].p99, intervals[len(intervals)-1].p99
	drift := "stable"
	if firstP99 > 0 {
		drift = fmt.Sprintf("%+.1f%%", 100*(float64(lastP99)-float64(firstP99))/float64(firstP99))
	}
	fmt.Printf("%-26s soak summary (%s @ target %d msgs/s): achieved %9.0f msgs/s | interval thr min=%9.0f max=%9.0f | p99 first=%s last=%s drift=%s | drops=%d\n",
		label, dur, target, achieved, minThr, maxThr,
		firstP99.Round(10*time.Microsecond), lastP99.Round(10*time.Microsecond), drift, backpressured.Load())
	if achieved < 0.98*float64(target) {
		fmt.Printf("%-26s WARNING: SATURATED — achieved only %.1f%% of target over the soak\n", label, 100*achieved/float64(target))
	}
}
