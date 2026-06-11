package log

import (
	"fmt"
	"testing"
	"time"
)

// benchLog creates a log tuned for benchmarking: large segments so rolling
// doesn't dominate, and the given flush policy.
func benchLog(b *testing.B, flushEvery int64) *Log {
	b.Helper()
	cfg := DefaultLogConfig()
	cfg.SegmentMaxBytes = 1 << 30
	cfg.FlushEveryMessages = flushEvery
	cfg.FlushInterval = time.Second
	l, err := NewLogWithConfig(b.TempDir(), cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { l.Close() })
	return l
}

func benchValue(size int) []byte {
	v := make([]byte, size)
	for i := range v {
		v[i] = byte(i % 251)
	}
	return v
}

func BenchmarkLogAppend(b *testing.B) {
	for _, size := range []int{100, 1024, 10240} {
		b.Run(fmt.Sprintf("size=%dB", size), func(b *testing.B) {
			l := benchLog(b, 0) // page-cache durability (Kafka-style default)
			v := benchValue(size)
			b.SetBytes(int64(size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := l.Append(v); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkLogAppendKeyed(b *testing.B) {
	l := benchLog(b, 0)
	v := benchValue(1024)
	key := []byte("benchmark-key-00000000")
	b.SetBytes(1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.AppendKeyed(key, v); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkLogAppendFsyncEach shows the cost of fsync-per-message durability
// (FlushEveryMessages=1). On darwin Go's File.Sync issues F_FULLFSYNC, so
// this is the worst-case floor.
func BenchmarkLogAppendFsyncEach(b *testing.B) {
	l := benchLog(b, 1)
	v := benchValue(1024)
	b.SetBytes(1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.Append(v); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLogRead(b *testing.B) {
	l := benchLog(b, 0)
	v := benchValue(1024)
	const n = 100000
	for i := 0; i < n; i++ {
		if _, err := l.Append(v); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.Read(int64(i % n)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLogReadBatch(b *testing.B) {
	l := benchLog(b, 0)
	v := benchValue(1024)
	const n = 100000
	for i := 0; i < n; i++ {
		if _, err := l.Append(v); err != nil {
			b.Fatal(err)
		}
	}
	const batchBytes = 1 << 20 // 1MB batches
	b.SetBytes(batchBytes)
	b.ResetTimer()
	offset := int64(0)
	for i := 0; i < b.N; i++ {
		msgs, next, err := l.ReadBatch(offset, batchBytes)
		if err != nil {
			b.Fatal(err)
		}
		if len(msgs) == 0 {
			offset = 0
			continue
		}
		offset = next % int64(n)
	}
}

// BenchmarkLogAppendBatch500 compares appending 500 x 1KB records as ONE
// batch envelope (one lock acquisition, one pwrite, one index op) against 500
// single-record appends. The per-record cost ratio is singles ns/op divided
// by (batch ns/op / 500).
func BenchmarkLogAppendBatch500(b *testing.B) {
	const (
		records    = 500
		recordSize = 1024
	)

	b.Run("batch", func(b *testing.B) {
		l := benchLog(b, 0)
		payload := benchValue(records * recordSize) // opaque 500-record payload
		b.SetBytes(records * recordSize)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := l.AppendBatch(records, 0, payload); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("singles", func(b *testing.B) {
		l := benchLog(b, 0)
		v := benchValue(recordSize)
		b.SetBytes(records * recordSize)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for r := 0; r < records; r++ {
				if _, err := l.Append(v); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}

func BenchmarkRecordEncodeDecode(b *testing.B) {
	v := benchValue(1024)
	key := []byte("key")
	b.SetBytes(1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		env := EncodeRecord(int64(i), key, v)
		if _, _, _, err := DecodeRecord(env); err != nil {
			b.Fatal(err)
		}
	}
}
