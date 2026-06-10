package broker

import (
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// benchBroker starts one standalone broker for in-process benchmarking.
func benchBroker(b *testing.B, port int) *Broker {
	b.Helper()
	addr := ":" + itoa(port)
	logDir := "/tmp/gofka/bench-logs-" + itoa(port)
	raftAddr := "127.0.0.1:" + itoa(port+10000)
	raftDir := "/tmp/gofka/bench-raft-" + itoa(port)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)
	b.Cleanup(func() {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	})

	br, err := NewBroker("bench-"+itoa(port), addr, logDir, raftAddr, raftDir)
	if err != nil {
		b.Fatal(err)
	}
	if err := br.Start(true, []string{raftAddr}); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { br.Stop() })

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if br.consensus.IsLeader() {
			return br
		}
		time.Sleep(50 * time.Millisecond)
	}
	b.Fatal("broker did not become leader")
	return nil
}

func benchPayload(size int) []byte {
	v := make([]byte, size)
	for i := range v {
		v[i] = byte(i % 251)
	}
	return v
}

// BenchmarkBrokerProduce measures the full broker-side produce path
// (metadata checks, ISR check, append, HW advance) without networking.
func BenchmarkBrokerProduce(b *testing.B) {
	for _, tc := range []struct {
		name string
		acks int32
		size int
	}{
		{"acks=1/1KB", 1, 1024},
		{"acks=all/1KB", -1, 1024}, // single replica: ISR={self}, HW advances on append
		{"acks=1/100B", 1, 100},
		{"acks=1/10KB", 1, 10240},
	} {
		b.Run(tc.name, func(b *testing.B) {
			br := benchBroker(b, 11000)
			if err := br.CreateTopic("bench", 1); err != nil {
				b.Fatal(err)
			}
			v := benchPayload(tc.size)
			// Warm the path (auto-reconcile etc).
			if _, err := br.ProduceMessageWithAcksToPartition("bench", 0, v, tc.acks, 5000); err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(tc.size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := br.ProduceMessageWithAcksToPartition("bench", 0, v, tc.acks, 5000); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkBrokerConsumeBatch measures broker-side batch consumption
// (HW-capped envelope decode + value extraction), 1MB batches of 1KB values.
func BenchmarkBrokerConsumeBatch(b *testing.B) {
	br := benchBroker(b, 11010)
	if err := br.CreateTopic("bench", 1); err != nil {
		b.Fatal(err)
	}
	v := benchPayload(1024)
	const n = 50000
	for i := 0; i < n; i++ {
		if _, err := br.ProduceMessageWithAcksToPartition("bench", 0, v, 1, 5000); err != nil {
			b.Fatal(err)
		}
	}
	const batchBytes = 1 << 20
	b.SetBytes(batchBytes)
	b.ResetTimer()
	offset := int64(0)
	for i := 0; i < b.N; i++ {
		msgs, _, err := br.ConsumeBatch("bench", 0, offset, batchBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(msgs) == 0 {
			offset = 0
			continue
		}
		offset = (offset + int64(len(msgs))) % n
	}
}

// BenchmarkBrokerProduceParallel measures aggregate throughput with
// concurrent producers across 8 partitions (one broker, in-process).
func BenchmarkBrokerProduceParallel(b *testing.B) {
	br := benchBroker(b, 11020)
	if err := br.CreateTopic("bench", 8); err != nil {
		b.Fatal(err)
	}
	v := benchPayload(1024)
	for p := int32(0); p < 8; p++ {
		if _, err := br.ProduceMessageWithAcksToPartition("bench", p, v, 1, 5000); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(1024)
	b.ResetTimer()
	var ctr int64
	b.RunParallel(func(pb *testing.PB) {
		p := int32(atomic.AddInt64(&ctr, 1) % 8)
		for pb.Next() {
			if _, err := br.ProduceMessageWithAcksToPartition("bench", p, v, 1, 5000); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkBrokerProduceParallelIdempotent is the parallel benchmark with
// idempotent producers (non-empty producer IDs), exercising the sharded
// producer-state check/record on every message.
func BenchmarkBrokerProduceParallelIdempotent(b *testing.B) {
	br := benchBroker(b, 11030)
	if err := br.CreateTopic("bench", 8); err != nil {
		b.Fatal(err)
	}
	v := benchPayload(1024)
	for p := int32(0); p < 8; p++ {
		if _, err := br.ProduceMessageWithAcksToPartition("bench", p, v, 1, 5000); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(1024)
	b.ResetTimer()
	var ctr int64
	b.RunParallel(func(pb *testing.PB) {
		id := atomic.AddInt64(&ctr, 1)
		p := int32(id % 8)
		pid := "bench-producer-" + itoa(int(id))
		seq := int64(0)
		for pb.Next() {
			if _, err := br.ProduceIdempotent("bench", p, v, 1, 5000, pid, seq); err != nil {
				b.Fatal(err)
			}
			seq++
		}
	})
}
