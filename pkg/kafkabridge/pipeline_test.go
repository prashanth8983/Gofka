package kafkabridge

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"runtime"
	"testing"
	"time"
)

// ---- raw-wire request builders (header v1 bodies, sizes prepended by frameBytes) ----

func frameBytes(req []byte) []byte {
	out := make([]byte, 4+len(req))
	binary.BigEndian.PutUint32(out, uint32(len(req)))
	copy(out[4:], req)
	return out
}

func produceReq(corrID int32, topic string, recs []Record) []byte {
	var w writer
	w.raw(reqHeader(apiProduce, 7, corrID))
	w.nullString() // transactional_id
	w.int16(1)     // acks
	w.int32(5000)  // timeout_ms
	w.arrayLen(1)
	w.string(topic)
	w.arrayLen(1)
	w.int32(0) // partition
	w.bytes(encodeRecordBatch(recs))
	return w.b
}

func fetchReq(corrID int32, topic string, offset int64, maxWaitMs, minBytes, partMaxBytes int32) []byte {
	var w writer
	w.raw(reqHeader(apiFetch, 6, corrID))
	w.int32(-1) // replica_id
	w.int32(maxWaitMs)
	w.int32(minBytes)
	w.int32(64 << 20) // max_bytes (request level; per-partition caps rule)
	w.int8(0)         // isolation_level
	w.arrayLen(1)
	w.string(topic)
	w.arrayLen(1)
	w.int32(0) // partition
	w.int64(offset)
	w.int64(0) // log_start_offset (v5+)
	w.int32(partMaxBytes)
	return w.b
}

// readResp reads one size-prefixed response payload.
func readResp(t *testing.T, br *bufio.Reader) []byte {
	t.Helper()
	var sizeBuf [4]byte
	if _, err := io.ReadFull(br, sizeBuf[:]); err != nil {
		t.Fatalf("read size: %v", err)
	}
	resp := make([]byte, binary.BigEndian.Uint32(sizeBuf[:]))
	if _, err := io.ReadFull(br, resp); err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp
}

// TestPipelinedResponsesInOrder blasts 50 interleaved requests with
// distinct correlation ids down one connection in a single write, then
// asserts the 50 responses come back in exact request order.
func TestPipelinedResponsesInOrder(t *testing.T) {
	b, conn := startStubServer(t)
	b.EnsureTopic("pipe")

	const n = 50
	var burst []byte
	for i := 0; i < n; i++ {
		corr := int32(1000 + i)
		var req []byte
		switch i % 3 {
		case 0, 1:
			req = produceReq(corr, "pipe", []Record{{Offset: 0, Value: []byte(fmt.Sprintf("v-%d", i))}})
		case 2:
			req = reqHeader(apiApiVersions, 1, corr)
		}
		burst = append(burst, frameBytes(req)...)
	}
	if _, err := conn.Write(burst); err != nil {
		t.Fatalf("write burst: %v", err)
	}

	conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	br := bufio.NewReader(conn)
	produced := 0
	for i := 0; i < n; i++ {
		resp := readResp(t, br)
		r := &reader{buf: resp}
		if corr := r.int32(); corr != int32(1000+i) {
			t.Fatalf("response %d: correlation id %d, want %d (out of order)", i, corr, 1000+i)
		}
		if i%3 != 2 { // produce response: check assigned offsets ascend
			if nt := r.arrayLen(); nt != 1 {
				t.Fatalf("response %d: %d topics", i, nt)
			}
			if name := r.string(); name != "pipe" {
				t.Fatalf("response %d: topic %q", i, name)
			}
			if np := r.arrayLen(); np != 1 {
				t.Fatalf("response %d: %d partitions", i, np)
			}
			r.int32() // partition index
			if ec := r.int16(); ec != errNone {
				t.Fatalf("response %d: produce error %d", i, ec)
			}
			if base := r.int64(); base != int64(produced) {
				t.Fatalf("response %d: base offset %d, want %d", i, base, produced)
			}
			produced++
		}
		if r.err != nil {
			t.Fatalf("response %d: parse error %v", i, r.err)
		}
	}
	if got, _ := b.LatestOffset("pipe", 0); got != int64(produced) {
		t.Fatalf("backend has %d records, want %d", got, produced)
	}
}

// TestPipelinedProduceFetchSameConn interleaves produce and fetch requests
// on one connection: every response must arrive in request order, fetches
// must observe the records produced by earlier requests on the same conn.
func TestPipelinedProduceFetchSameConn(t *testing.T) {
	b, conn := startStubServer(t)
	b.EnsureTopic("mix")

	const pairs = 20
	var burst []byte
	for i := 0; i < pairs; i++ {
		burst = append(burst, frameBytes(produceReq(int32(2*i), "mix",
			[]Record{{Offset: 0, Value: []byte(fmt.Sprintf("m-%d", i))}}))...)
		// Fetch everything from 0; maxWait 0 + minBytes 0 = no long poll.
		burst = append(burst, frameBytes(fetchReq(int32(2*i+1), "mix", 0, 0, 0, 1<<20))...)
	}
	if _, err := conn.Write(burst); err != nil {
		t.Fatalf("write burst: %v", err)
	}

	conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	br := bufio.NewReader(conn)
	for i := 0; i < 2*pairs; i++ {
		resp := readResp(t, br)
		r := &reader{buf: resp}
		if corr := r.int32(); corr != int32(i) {
			t.Fatalf("response %d: correlation id %d (out of order)", i, corr)
		}
		if i%2 == 1 { // fetch response
			r.int32() // throttle
			if nt := r.arrayLen(); nt != 1 {
				t.Fatalf("fetch %d: %d topics", i, nt)
			}
			r.string() // topic
			if np := r.arrayLen(); np != 1 {
				t.Fatalf("fetch %d: %d partitions", i, np)
			}
			r.int32() // index
			if ec := r.int16(); ec != errNone {
				t.Fatalf("fetch %d: error %d", i, ec)
			}
			hw := r.int64()
			// The produce with correlation id i-1 was handled first, so
			// the high watermark must already include it.
			if want := int64(i/2 + 1); hw != want {
				t.Fatalf("fetch %d: high watermark %d, want %d", i, hw, want)
			}
		}
	}
}

// TestNoGoroutineLeakOnAbruptDisconnect slams connections shut mid-
// pipeline — with queued produces, a parked fetch long-poll and a
// truncated trailing frame — and verifies every per-connection goroutine
// (reader/handler/writer) exits.
func TestNoGoroutineLeakOnAbruptDisconnect(t *testing.T) {
	runtime.GC()
	baseline := runtime.NumGoroutine()

	b := newStubBackend()
	b.EnsureTopic("leak")
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	b.port = int32(ln.Addr().(*net.TCPAddr).Port)
	srv := NewServer(b)
	go srv.Serve(ln)

	for c := 0; c < 8; c++ {
		conn, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial %d: %v", c, err)
		}
		var burst []byte
		for j := 0; j < 20; j++ {
			burst = append(burst, frameBytes(produceReq(int32(j), "leak",
				[]Record{{Offset: 0, Value: bytes.Repeat([]byte("x"), 512)}}))...)
		}
		// A long-poll fetch (minBytes unsatisfiable, 10s wait): teardown
		// must cancel it, not wait it out.
		burst = append(burst, frameBytes(fetchReq(99, "leak", 0, 10000, 1<<30, 1<<20))...)
		// And a truncated frame: size claims 64 bytes, only 5 arrive.
		var trunc [4]byte
		binary.BigEndian.PutUint32(trunc[:], 64)
		burst = append(burst, trunc[:]...)
		burst = append(burst, []byte("stub!")...)
		if _, err := conn.Write(burst); err != nil {
			t.Fatalf("write %d: %v", c, err)
		}
		conn.Close() // abrupt: responses never read
	}

	if err := srv.Close(); err != nil {
		t.Fatalf("server close: %v", err)
	}

	// srv.Close waits for serveConn handlers; give the runtime a moment
	// to actually retire the goroutines, then compare against baseline.
	deadline := time.Now().Add(10 * time.Second)
	for {
		runtime.GC()
		if n := runtime.NumGoroutine(); n <= baseline+2 {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			t.Fatalf("goroutines leaked: baseline %d, now %d\n%s",
				baseline, runtime.NumGoroutine(), buf[:n])
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// BenchmarkBridgePipelinedProduce measures the transport in isolation: a
// raw-wire client pipelines produce requests (100 x 1 KiB records per
// batch) at full depth against the batchFake in discard mode, so neither
// client-side librarying nor storage costs pollute the number.
func BenchmarkBridgePipelinedProduce(b *testing.B) {
	fb := newBatchFake()
	fb.ensureTopic("bench")
	fb.discard = true

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	fb.port = int32(ln.Addr().(*net.TCPAddr).Port)
	srv := NewServer(fb)
	go srv.Serve(ln)
	defer srv.Close()

	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		b.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	const recsPerReq = 100
	val := bytes.Repeat([]byte("p"), 1024)
	recs := make([]Record, recsPerReq)
	for i := range recs {
		recs[i] = Record{Offset: int64(i), Value: val}
	}
	frame := frameBytes(produceReq(7, "bench", recs))

	b.SetBytes(int64(len(frame)))
	b.ResetTimer()

	errCh := make(chan error, 1)
	go func() {
		bw := bufio.NewWriterSize(conn, 256<<10)
		for i := 0; i < b.N; i++ {
			if _, err := bw.Write(frame); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- bw.Flush()
	}()

	br := bufio.NewReaderSize(conn, 64<<10)
	var sizeBuf [4]byte
	resp := make([]byte, 256)
	for i := 0; i < b.N; i++ {
		if _, err := io.ReadFull(br, sizeBuf[:]); err != nil {
			b.Fatalf("read size (resp %d/%d): %v", i, b.N, err)
		}
		sz := binary.BigEndian.Uint32(sizeBuf[:])
		if int(sz) > len(resp) {
			resp = make([]byte, sz)
		}
		if _, err := io.ReadFull(br, resp[:sz]); err != nil {
			b.Fatalf("read body: %v", err)
		}
	}
	if err := <-errCh; err != nil {
		b.Fatalf("writer: %v", err)
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)*recsPerReq/b.Elapsed().Seconds(), "records/s")
}
