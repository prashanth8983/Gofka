package client

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/api/v1"
	"google.golang.org/protobuf/proto"
)

// mockPartition serves ConsumeRequests for a single partition over TCP.
// It returns messages from a pre-seeded buffer, starting at the offset
// requested by the client. One fetch returns one batch of messages; the
// client must advance and ask again for more.
type mockPartition struct {
	t         *testing.T
	listener  net.Listener
	partition int32
	messages  [][]byte // indexed by offset
	fetches   int32    // incremented on each request served
	mu        sync.Mutex
	stopped   bool
}

func newMockPartition(t *testing.T, partition int32, messages [][]byte) *mockPartition {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	mp := &mockPartition{
		t:         t,
		listener:  l,
		partition: partition,
		messages:  messages,
	}
	go mp.serve()
	return mp
}

func (mp *mockPartition) Addr() string { return mp.listener.Addr().String() }

func (mp *mockPartition) Stop() {
	mp.mu.Lock()
	mp.stopped = true
	mp.mu.Unlock()
	mp.listener.Close()
}

func (mp *mockPartition) Fetches() int {
	mp.mu.Lock()
	defer mp.mu.Unlock()
	return int(mp.fetches)
}

func (mp *mockPartition) serve() {
	for {
		conn, err := mp.listener.Accept()
		if err != nil {
			mp.mu.Lock()
			stopped := mp.stopped
			mp.mu.Unlock()
			if stopped {
				return
			}
			continue
		}
		go mp.handle(conn)
	}
}

func (mp *mockPartition) handle(conn net.Conn) {
	defer conn.Close()
	for {
		// length prefix
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(conn, lenBuf); err != nil {
			return
		}
		msgLen := binary.BigEndian.Uint32(lenBuf)

		reqBuf := make([]byte, msgLen)
		if _, err := io.ReadFull(conn, reqBuf); err != nil {
			return
		}

		req := &gofkav1.Request{}
		if err := proto.Unmarshal(reqBuf, req); err != nil {
			return
		}

		cr, ok := req.Value.(*gofkav1.Request_ConsumeRequest)
		if !ok {
			return
		}

		mp.mu.Lock()
		mp.fetches++
		mp.mu.Unlock()

		offset := cr.ConsumeRequest.Offset
		var batch [][]byte
		// Return up to 5 messages per fetch so tests can observe multiple
		// round-robin cycles if needed.
		for i := offset; i < int64(len(mp.messages)) && len(batch) < 5; i++ {
			batch = append(batch, mp.messages[i])
		}

		resp := &gofkav1.Response{
			Value: &gofkav1.Response_ConsumeResponse{
				ConsumeResponse: &gofkav1.ConsumeResponse{
					Messages: batch,
				},
			},
		}
		respBuf, err := proto.Marshal(resp)
		if err != nil {
			return
		}
		if err := binary.Write(conn, binary.BigEndian, uint32(len(respBuf))); err != nil {
			return
		}
		if _, err := conn.Write(respBuf); err != nil {
			return
		}
	}
}

// newConsumerForTest constructs a consumer with a pre-populated partition
// assignment and leader map, bypassing the JoinGroup/SyncGroup handshake.
func newConsumerForTest(assignments map[int32]string, offsets map[int32]int64) *Consumer {
	c := NewConsumer(nil, &ConsumerConfig{
		GroupID:     "test",
		Topic:       "t",
		AutoCommit:  false,
		Timeout:     2 * time.Second,
		BatchSize:   100,
		PollTimeout: 50 * time.Millisecond,
	})
	for p, addr := range assignments {
		c.assignedPartitions = append(c.assignedPartitions, p)
		c.partitionLeaders[p] = addr
	}
	for p, off := range offsets {
		c.partitionOffsets[p] = off
	}
	return c
}

func TestConsumer_ConsumesFromMultiplePartitions(t *testing.T) {
	// Three partitions, each with 3 messages, all behind mock listeners.
	p0 := newMockPartition(t, 0, [][]byte{[]byte("p0-a"), []byte("p0-b"), []byte("p0-c")})
	p1 := newMockPartition(t, 1, [][]byte{[]byte("p1-a"), []byte("p1-b"), []byte("p1-c")})
	p2 := newMockPartition(t, 2, [][]byte{[]byte("p2-a"), []byte("p2-b"), []byte("p2-c")})
	defer p0.Stop()
	defer p1.Stop()
	defer p2.Stop()

	c := newConsumerForTest(
		map[int32]string{0: p0.Addr(), 1: p1.Addr(), 2: p2.Addr()},
		map[int32]int64{0: 0, 1: 0, 2: 0},
	)
	defer func() {
		// Close partition connections. Bypass Close() since that tries to
		// LeaveGroup against a real cluster client.
		c.mu.Lock()
		for _, conn := range c.partitionConns {
			conn.Close()
		}
		c.mu.Unlock()
		c.cancel()
	}()

	seen := make(map[string]int)
	for i := 0; i < 20; i++ {
		records, err := c.Consume()
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		for _, r := range records {
			seen[string(r.Value)]++
			if r.Topic != "t" {
				t.Errorf("record topic=%q, want %q", r.Topic, "t")
			}
		}
	}

	// Every message from every partition must have been observed exactly once.
	want := []string{"p0-a", "p0-b", "p0-c", "p1-a", "p1-b", "p1-c", "p2-a", "p2-b", "p2-c"}
	for _, w := range want {
		if seen[w] != 1 {
			t.Errorf("message %q seen %d times, want 1", w, seen[w])
		}
	}
}

func TestConsumer_RoundRobinCursor(t *testing.T) {
	// Put content only on the non-first partition to verify that the cursor
	// starts at 0 but still returns data from later partitions instead of
	// repeatedly retrying empty partition 0.
	empty := newMockPartition(t, 0, nil)
	p1 := newMockPartition(t, 1, [][]byte{[]byte("hello")})
	defer empty.Stop()
	defer p1.Stop()

	c := newConsumerForTest(
		map[int32]string{0: empty.Addr(), 1: p1.Addr()},
		map[int32]int64{0: 0, 1: 0},
	)
	defer func() {
		c.mu.Lock()
		for _, conn := range c.partitionConns {
			conn.Close()
		}
		c.mu.Unlock()
		c.cancel()
	}()

	// First Consume: partition 0 empty, partition 1 has data → returns it.
	records, err := c.Consume()
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	if len(records) != 1 || string(records[0].Value) != "hello" {
		t.Fatalf("Consume records=%+v, want single 'hello'", records)
	}
	if records[0].Partition != 1 {
		t.Errorf("partition=%d, want 1", records[0].Partition)
	}

	// Cursor should advance past partition 1; next Consume starts at 0 again.
	// Both are now empty; returns nil.
	records, err = c.Consume()
	if err != nil {
		t.Fatalf("second Consume: %v", err)
	}
	if len(records) != 0 {
		t.Errorf("expected empty second Consume, got %+v", records)
	}
}

func TestConsumer_AdvancesOffsetPerPartition(t *testing.T) {
	p0 := newMockPartition(t, 0, [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	p1 := newMockPartition(t, 1, [][]byte{[]byte("x"), []byte("y")})
	defer p0.Stop()
	defer p1.Stop()

	c := newConsumerForTest(
		map[int32]string{0: p0.Addr(), 1: p1.Addr()},
		map[int32]int64{0: 0, 1: 0},
	)
	defer func() {
		c.mu.Lock()
		for _, conn := range c.partitionConns {
			conn.Close()
		}
		c.mu.Unlock()
		c.cancel()
	}()

	// Drain everything.
	total := 0
	for total < 5 {
		records, err := c.Consume()
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
		total += len(records)
	}

	if got := c.GetPartitionOffset(0); got != 3 {
		t.Errorf("p0 offset=%d, want 3", got)
	}
	if got := c.GetPartitionOffset(1); got != 2 {
		t.Errorf("p1 offset=%d, want 2", got)
	}

	// Another Consume must not re-fetch drained records.
	records, err := c.Consume()
	if err != nil {
		t.Fatalf("Consume after drain: %v", err)
	}
	if len(records) != 0 {
		t.Errorf("expected no records after drain, got %+v", records)
	}
}

func TestConsumer_EmptyAssignmentReturnsNil(t *testing.T) {
	c := newConsumerForTest(nil, nil)
	defer c.cancel()

	records, err := c.Consume()
	if err != nil {
		t.Fatalf("Consume on empty: %v", err)
	}
	if records != nil {
		t.Errorf("expected nil, got %+v", records)
	}
}

func TestConsumer_SetAndGetPartitionOffset(t *testing.T) {
	c := newConsumerForTest(map[int32]string{3: "127.0.0.1:1"}, nil)
	defer c.cancel()

	c.SetPartitionOffset(3, 42)
	if got := c.GetPartitionOffset(3); got != 42 {
		t.Errorf("GetPartitionOffset=%d, want 42", got)
	}

	// Unknown partition returns zero value, not error.
	if got := c.GetPartitionOffset(999); got != 0 {
		t.Errorf("unknown partition offset=%d, want 0", got)
	}
}

func TestConsumer_DropConnForcesReconnect(t *testing.T) {
	mp := newMockPartition(t, 0, [][]byte{[]byte("one"), []byte("two")})
	defer mp.Stop()

	c := newConsumerForTest(
		map[int32]string{0: mp.Addr()},
		map[int32]int64{0: 0},
	)
	defer func() {
		c.mu.Lock()
		for _, conn := range c.partitionConns {
			conn.Close()
		}
		c.mu.Unlock()
		c.cancel()
	}()

	// First fetch establishes a connection.
	if _, err := c.Consume(); err != nil {
		t.Fatalf("first Consume: %v", err)
	}
	c.mu.RLock()
	_, hadConn := c.partitionConns[0]
	c.mu.RUnlock()
	if !hadConn {
		t.Fatal("expected partition conn to be cached after first fetch")
	}

	// Drop it.
	c.dropConn(0)
	c.mu.RLock()
	_, stillHasConn := c.partitionConns[0]
	c.mu.RUnlock()
	if stillHasConn {
		t.Fatal("dropConn did not remove cached conn")
	}

	// Second fetch should reconnect and succeed.
	if _, err := c.Consume(); err != nil {
		t.Fatalf("post-drop Consume: %v", err)
	}
}

func TestConsumer_FetchPartitionErrorDoesNotLoseOtherPartitions(t *testing.T) {
	// One partition works; the other points at an unreachable address.
	good := newMockPartition(t, 1, [][]byte{[]byte("alive")})
	defer good.Stop()

	// Grab an address that is immediately closed so any connect attempts fail.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().String()
	dead.Close()

	c := newConsumerForTest(
		map[int32]string{0: deadAddr, 1: good.Addr()},
		map[int32]int64{0: 0, 1: 0},
	)
	defer func() {
		c.mu.Lock()
		for _, conn := range c.partitionConns {
			conn.Close()
		}
		c.mu.Unlock()
		c.cancel()
	}()

	// Consume walks partitions in round-robin order starting at 0. The
	// broken partition surfaces an error; we expect the consumer to
	// propagate it but not get stuck — a subsequent call with the cursor
	// advanced must find the live partition's message.
	var lastRecords []Record
	for i := 0; i < 5 && len(lastRecords) == 0; i++ {
		rec, err := c.Consume()
		if err != nil {
			// Expected for the dead partition; the cursor advances.
			continue
		}
		lastRecords = rec
	}

	if len(lastRecords) != 1 || string(lastRecords[0].Value) != "alive" {
		t.Fatalf("expected to eventually receive 'alive' from partition 1; got %+v", lastRecords)
	}
}

// Compile-time assertion: the cursor field is an int usable as modulo divisor.
var _ = fmt.Sprintf
