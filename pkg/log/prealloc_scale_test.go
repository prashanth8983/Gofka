package log

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// Experiment: 8 logs, 8 goroutines, with vs without background flush.
func TestParallelAppendScaling(t *testing.T) {
	run := func(name string, flushInterval time.Duration, prealloc bool) {
		const perG = 20000
		mk := func(i int) *Log {
			cfg := DefaultLogConfig()
			cfg.SegmentMaxBytes = 1 << 30
			cfg.FlushInterval = flushInterval
			cfg.PreallocateSegments = prealloc
			l, err := NewLogWithConfig(t.TempDir(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { l.Close() })
			return l
		}
		v := make([]byte, 1024)

		// serial baseline on one log
		l0 := mk(0)
		start := time.Now()
		for i := 0; i < perG; i++ {
			l0.Append(v)
		}
		serial := time.Since(start)

		logs := make([]*Log, 8)
		for i := range logs {
			logs[i] = mk(i + 1)
		}
		var wg sync.WaitGroup
		start = time.Now()
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(l *Log) {
				defer wg.Done()
				for i := 0; i < perG; i++ {
					l.Append(v)
				}
			}(logs[g])
		}
		wg.Wait()
		par := time.Since(start)
		fmt.Printf("%-40s serial(1x20k)=%v  parallel(8x20k)=%v  scaling=%.2fx\n",
			name, serial, par, float64(serial)*8/float64(par))
	}
	run("prealloc=true flush=100ms", 100*time.Millisecond, true)
	run("prealloc=true flush=10s", 10*time.Second, true)
	run("prealloc=false flush=10s", 10*time.Second, false)
}
