package broker

import (
	"os"
	"sync"
	"testing"
	"time"
)

func nowNano() int64 { return time.Now().UnixNano() }

// TestFSWriteScaling is a diagnostic (skipped unless -run explicitly selects
// it with FSSCALE=1): it measures whether parallel 1KB appending pwrites to
// distinct files scale on this filesystem, independent of any broker code.
func TestFSWriteScaling(t *testing.T) {
	dir := t.TempDir()
	const n = 5000
	buf := make([]byte, 1024)

	mkFiles := func(tag string, count int) []*os.File {
		files := make([]*os.File, count)
		for i := range files {
			f, err := os.OpenFile(dir+"/f-"+tag+"-"+itoa(i), os.O_CREATE|os.O_RDWR, 0644)
			if err != nil {
				t.Fatal(err)
			}
			files[i] = f
		}
		return files
	}

	// Serial: one goroutine, one file.
	serial := mkFiles("s", 1)
	start := nowNano()
	off := int64(0)
	for i := 0; i < n; i++ {
		if _, err := serial[0].WriteAt(buf, off); err != nil {
			t.Fatal(err)
		}
		off += int64(len(buf))
	}
	serialNs := nowNano() - start
	t.Logf("serial:   %d writes in %.1fms -> %.0f ns/op", n, float64(serialNs)/1e6, float64(serialNs)/float64(n))

	// Parallel: 8 goroutines, 8 files.
	par := mkFiles("p", 8)
	start = nowNano()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(f *os.File) {
			defer wg.Done()
			off := int64(0)
			for i := 0; i < n; i++ {
				if _, err := f.WriteAt(buf, off); err != nil {
					t.Error(err)
					return
				}
				off += int64(len(buf))
			}
		}(par[g])
	}
	wg.Wait()
	parNs := nowNano() - start
	totalOps := 8 * n
	t.Logf("parallel: %d writes in %.1fms -> %.0f ns/op aggregate (%.2fx serial throughput)",
		totalOps, float64(parNs)/1e6, float64(parNs)/float64(totalOps),
		(float64(totalOps)/float64(parNs))/(float64(n)/float64(serialNs)))

	// Parallel into PREALLOCATED files (no file extension on each write).
	pre := mkFiles("pre", 8)
	for _, f := range pre {
		if err := f.Truncate(int64(n) * int64(len(buf))); err != nil {
			t.Fatal(err)
		}
	}
	start = nowNano()
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(f *os.File) {
			defer wg.Done()
			off := int64(0)
			for i := 0; i < n; i++ {
				if _, err := f.WriteAt(buf, off); err != nil {
					t.Error(err)
					return
				}
				off += int64(len(buf))
			}
		}(pre[g])
	}
	wg.Wait()
	preNs := nowNano() - start
	t.Logf("parallel-prealloc: %d writes in %.1fms -> %.0f ns/op aggregate (%.2fx serial throughput)",
		totalOps, float64(preNs)/1e6, float64(preNs)/float64(totalOps),
		(float64(totalOps)/float64(preNs))/(float64(n)/float64(serialNs)))
}
