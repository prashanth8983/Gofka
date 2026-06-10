package kafkabridge

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// stubBackend is a minimal in-memory Backend for raw-wire protocol tests.
type stubBackend struct {
	mu     sync.Mutex
	port   int32
	topics map[string][]Record // single partition (0) per topic
}

func newStubBackend() *stubBackend {
	return &stubBackend{topics: make(map[string][]Record)}
}

func (s *stubBackend) BrokerInfo() (int32, string, int32) { return 1, "127.0.0.1", s.port }

func (s *stubBackend) Topics() []TopicInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []TopicInfo
	for name := range s.topics {
		out = append(out, TopicInfo{Name: name, Partitions: 1, LeaderID: 1})
	}
	return out
}

func (s *stubBackend) EnsureTopic(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.topics[name]; !ok {
		s.topics[name] = nil
	}
	return nil
}

func (s *stubBackend) Produce(topic string, partition int32, key, value []byte) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	recs, ok := s.topics[topic]
	if !ok || partition != 0 {
		return 0, ErrUnknownTopicOrPartition
	}
	off := int64(len(recs))
	s.topics[topic] = append(recs, Record{Offset: off, Key: key, Value: value})
	return off, nil
}

func (s *stubBackend) Fetch(topic string, partition int32, offset int64, maxBytes int32) ([]Record, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	recs, ok := s.topics[topic]
	if !ok || partition != 0 {
		return nil, 0, ErrUnknownTopicOrPartition
	}
	hw := int64(len(recs))
	if offset > hw || offset < 0 {
		return nil, hw, ErrOffsetOutOfRange
	}
	var out []Record
	var n int32
	for _, r := range recs[offset:] {
		out = append(out, r)
		n += int32(len(r.Key) + len(r.Value) + 32)
		if n >= maxBytes {
			break
		}
	}
	return out, hw, nil
}

func (s *stubBackend) EarliestOffset(topic string, partition int32) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.topics[topic]; !ok || partition != 0 {
		return 0, ErrUnknownTopicOrPartition
	}
	return 0, nil
}

func (s *stubBackend) LatestOffset(topic string, partition int32) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	recs, ok := s.topics[topic]
	if !ok || partition != 0 {
		return 0, ErrUnknownTopicOrPartition
	}
	return int64(len(recs)), nil
}

// startStubServer serves a stubBackend on a random port and returns the
// backend and a connected client conn.
func startStubServer(t *testing.T) (*stubBackend, net.Conn) {
	t.Helper()
	b := newStubBackend()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	b.port = int32(ln.Addr().(*net.TCPAddr).Port)
	srv := NewServer(b)
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return b, conn
}

// roundTrip frames req (header+body, without size), sends it and returns
// the response payload (without size).
func roundTrip(t *testing.T, conn net.Conn, req []byte) []byte {
	t.Helper()
	frame := make([]byte, 4+len(req))
	binary.BigEndian.PutUint32(frame, uint32(len(req)))
	copy(frame[4:], req)
	if _, err := conn.Write(frame); err != nil {
		t.Fatalf("write: %v", err)
	}
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var sizeBuf [4]byte
	if _, err := io.ReadFull(conn, sizeBuf[:]); err != nil {
		t.Fatalf("read size: %v", err)
	}
	resp := make([]byte, binary.BigEndian.Uint32(sizeBuf[:]))
	if _, err := io.ReadFull(conn, resp); err != nil {
		t.Fatalf("read body: %v", err)
	}
	return resp
}

// header builds a v1 request header.
func reqHeader(apiKey, version int16, corrID int32) []byte {
	var w writer
	w.int16(apiKey)
	w.int16(version)
	w.int32(corrID)
	w.string("kafkabridge-test")
	return w.b
}

func TestApiVersionsV1(t *testing.T) {
	_, conn := startStubServer(t)
	resp := roundTrip(t, conn, reqHeader(apiApiVersions, 1, 77))

	r := &reader{buf: resp}
	if corr := r.int32(); corr != 77 {
		t.Fatalf("correlation id %d, want 77", corr)
	}
	if ec := r.int16(); ec != errNone {
		t.Fatalf("error code %d", ec)
	}
	n := r.arrayLen()
	if int(n) != len(supportedAPIs) {
		t.Fatalf("%d api keys, want %d", n, len(supportedAPIs))
	}
	got := make(map[int16]apiRange)
	for i := int32(0); i < n; i++ {
		k := r.int16()
		got[k] = apiRange{r.int16(), r.int16()}
	}
	r.int32() // throttle
	if r.err != nil || r.off != len(resp) {
		t.Fatalf("response not fully consumed (err=%v off=%d len=%d)", r.err, r.off, len(resp))
	}
	for k, want := range supportedAPIs {
		if got[k] != want {
			t.Errorf("api %d advertised %+v, want %+v", k, got[k], want)
		}
	}
}

// TestApiVersionsV3Fallback verifies the KIP-511 path: a flexible (v3)
// ApiVersions request gets a v0-encoded body with UNSUPPORTED_VERSION plus
// the supported ranges, so clients can downgrade.
func TestApiVersionsV3Fallback(t *testing.T) {
	_, conn := startStubServer(t)

	// Header v2: like v1 plus tagged fields; body (compact strings) —
	// the bridge must answer from the header alone.
	var w writer
	w.int16(apiApiVersions)
	w.int16(3)
	w.int32(42)
	w.string("kgo")
	w.int8(0)                          // header tagged fields: none
	w.raw([]byte{4})                   // compact string "kgo" len+1... client software name
	w.raw([]byte{'k', 'g', 'o'})       //
	w.raw([]byte{2, '1'})              // compact client software version "1"
	w.int8(0)                          // body tagged fields
	resp := roundTrip(t, conn, w.b)

	r := &reader{buf: resp}
	if corr := r.int32(); corr != 42 {
		t.Fatalf("correlation id %d, want 42", corr)
	}
	if ec := r.int16(); ec != errUnsupportedVersion {
		t.Fatalf("error code %d, want %d", ec, errUnsupportedVersion)
	}
	n := r.arrayLen()
	if int(n) != len(supportedAPIs) {
		t.Fatalf("%d api keys, want %d", n, len(supportedAPIs))
	}
	for i := int32(0); i < n; i++ {
		r.int16()
		r.int16()
		r.int16()
	}
	// v0 body: no throttle field.
	if r.err != nil || r.off != len(resp) {
		t.Fatalf("v0 fallback body malformed (err=%v off=%d len=%d)", r.err, r.off, len(resp))
	}
}

func TestListOffsetsV2(t *testing.T) {
	b, conn := startStubServer(t)
	b.EnsureTopic("lo-topic")
	for i := 0; i < 7; i++ {
		if _, err := b.Produce("lo-topic", 0, nil, []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}

	req := reqHeader(apiListOffsets, 2, 9)
	var w writer
	w.raw(req)
	w.int32(-1) // replica_id
	w.int8(0)   // isolation_level
	w.arrayLen(1)
	w.string("lo-topic")
	w.arrayLen(2)
	w.int32(0)
	w.int64(-2) // earliest
	w.int32(0)
	w.int64(-1) // latest
	resp := roundTrip(t, conn, w.b)

	r := &reader{buf: resp}
	if corr := r.int32(); corr != 9 {
		t.Fatalf("correlation id %d", corr)
	}
	r.int32() // throttle
	if n := r.arrayLen(); n != 1 {
		t.Fatalf("topics %d", n)
	}
	if name := r.string(); name != "lo-topic" {
		t.Fatalf("topic %q", name)
	}
	if n := r.arrayLen(); n != 2 {
		t.Fatalf("partitions %d", n)
	}
	type res struct {
		errCode int16
		offset  int64
	}
	got := map[int64]res{}
	for i := 0; i < 2; i++ {
		r.int32() // partition index
		ec := r.int16()
		r.int64() // timestamp
		got[int64(i)] = res{ec, r.int64()}
	}
	if r.err != nil || r.off != len(resp) {
		t.Fatalf("response not fully consumed")
	}
	if got[0] != (res{errNone, 0}) {
		t.Errorf("earliest = %+v, want offset 0", got[0])
	}
	if got[1] != (res{errNone, 7}) {
		t.Errorf("latest = %+v, want offset 7", got[1])
	}
}

func TestMetadataAutoCreate(t *testing.T) {
	b, conn := startStubServer(t)

	req := reqHeader(apiMetadata, 4, 3)
	var w writer
	w.raw(req)
	w.arrayLen(1)
	w.string("fresh-topic")
	w.bool(true) // allow_auto_topic_creation
	resp := roundTrip(t, conn, w.b)

	r := &reader{buf: resp}
	r.int32() // correlation
	r.int32() // throttle
	if n := r.arrayLen(); n != 1 {
		t.Fatalf("brokers %d, want 1", n)
	}
	nodeID := r.int32()
	host := r.string()
	port := r.int32()
	r.int16() // rack (null)
	r.int16() // cluster id (null)
	ctrl := r.int32()
	if nodeID != 1 || host != "127.0.0.1" || port != b.port || ctrl != 1 {
		t.Fatalf("broker block: id=%d host=%s port=%d ctrl=%d", nodeID, host, port, ctrl)
	}
	if n := r.arrayLen(); n != 1 {
		t.Fatalf("topics %d, want 1", n)
	}
	if ec := r.int16(); ec != errNone {
		t.Fatalf("topic error %d", ec)
	}
	if name := r.string(); name != "fresh-topic" {
		t.Fatalf("topic %q", name)
	}
	r.int8() // is_internal
	if n := r.arrayLen(); n != 1 {
		t.Fatalf("partitions %d, want 1", n)
	}
	if r.err != nil {
		t.Fatalf("parse: %v", r.err)
	}

	// And the backend really created it.
	if _, err := b.LatestOffset("fresh-topic", 0); err != nil {
		t.Fatalf("topic not created in backend: %v", err)
	}
}
