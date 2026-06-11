// Package kafkabridge implements a minimal, honest subset of the Apache
// Kafka wire protocol on top of a narrow Backend interface, so that real
// Kafka clients (franz-go, librdkafka/kcat, ...) can produce to and consume
// from a Gofka broker using direct partition assignment.
//
// Supported APIs (advertised via ApiVersions; everything non-flexible, so
// request header v1 / response header v0 throughout):
//
//	Produce        (0)  v3-v7   record batch v2 (magic 2) only
//	Fetch          (1)  v4-v6   responses encoded as uncompressed batch v2
//	ListOffsets    (2)  v1-v2   timestamps -2 (earliest) and -1 (latest)
//	Metadata       (3)  v1-v4   single-node; unknown topics auto-created
//	ApiVersions    (18) v0-v2   v3+ answered with UNSUPPORTED_VERSION + v0 body
//	InitProducerId (22) v0-v1   synthetic producer id; no real dedup
//
// Out of scope (documented limitations): consumer groups over the Kafka
// protocol (JoinGroup et al.; Gofka groups live on the native protocol),
// transactions / control batches, flexible (tagged-field) request versions,
// zstd compression, idempotence enforcement (producer ids/sequences in
// produced batches are accepted but not deduplicated), and per-record
// timestamps/headers (timestamps are returned as -1, headers are dropped).
package kafkabridge

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
)

// Record is a single message exchanged with Kafka clients.
type Record struct {
	Offset int64
	Key    []byte
	Value  []byte
}

// TopicInfo describes a topic for Metadata responses. Partitions are
// numbered 0..Partitions-1 and are all led by LeaderID (single-node
// semantics).
type TopicInfo struct {
	Name       string
	Partitions int32
	LeaderID   int32
}

// Backend is the narrow surface the bridge needs from a message broker.
// Implementations should return ErrUnknownTopicOrPartition and
// ErrOffsetOutOfRange where applicable so the bridge can map them to the
// corresponding Kafka error codes.
type Backend interface {
	// BrokerInfo returns this bridge's advertised identity.
	BrokerInfo() (nodeID int32, host string, port int32)
	// Topics lists all known topics.
	Topics() []TopicInfo
	// EnsureTopic auto-creates an unknown topic with 1 partition.
	// Creating an existing topic must be a no-op.
	EnsureTopic(name string) error
	// Produce appends one record and returns its offset.
	Produce(topic string, partition int32, key, value []byte) (offset int64, err error)
	// Fetch reads records starting at offset, up to roughly maxBytes.
	// An offset equal to the high watermark returns an empty batch.
	Fetch(topic string, partition int32, offset int64, maxBytes int32) (records []Record, highWatermark int64, err error)
	// EarliestOffset returns the log start offset.
	EarliestOffset(topic string, partition int32) (int64, error)
	// LatestOffset returns the next offset to be assigned (= high watermark).
	LatestOffset(topic string, partition int32) (int64, error)
}

// Sentinel errors Backend implementations may return; the bridge maps them
// to Kafka error codes (3 and 1 respectively).
var (
	ErrUnknownTopicOrPartition = errors.New("kafkabridge: unknown topic or partition")
	ErrOffsetOutOfRange        = errors.New("kafkabridge: offset out of range")
)

// maxFrameSize bounds a single request frame (100 MiB, matching Kafka's
// default socket.request.max.bytes order of magnitude).
const maxFrameSize = 100 << 20

// Connection pipelining parameters.
const (
	// pipelineDepth bounds how many parsed-but-unanswered requests a
	// single connection may have in flight. franz-go keeps up to 5
	// produce requests in flight per connection by default; 16 leaves
	// headroom for mixed produce+fetch pipelines without unbounded
	// per-connection memory.
	pipelineDepth = 16
	// connBufSize sizes the per-connection bufio.Reader/Writer (64 KiB),
	// eliminating tiny-read syscalls for the 4-byte frame headers and
	// batching small responses into a single write syscall.
	connBufSize = 64 << 10
)

// Server serves the Kafka wire protocol over a listener.
type Server struct {
	backend Backend

	mu     sync.Mutex
	ln     net.Listener
	conns  map[net.Conn]struct{}
	closed bool

	done chan struct{}
	wg   sync.WaitGroup

	producerIDMu sync.Mutex
	producerID   int64
}

// NewServer returns a Server bridging Kafka clients onto b.
func NewServer(b Backend) *Server {
	return &Server{
		backend: b,
		conns:   make(map[net.Conn]struct{}),
		done:    make(chan struct{}),
	}
}

// Serve accepts connections on l until Close is called or the listener
// fails. It returns nil after a graceful Close.
func (s *Server) Serve(l net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errors.New("kafkabridge: server closed")
	}
	s.ln = l
	s.mu.Unlock()

	for {
		conn, err := l.Accept()
		if err != nil {
			select {
			case <-s.done:
				return nil
			default:
				return err
			}
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.serveConn(conn)
			s.mu.Lock()
			delete(s.conns, conn)
			s.mu.Unlock()
		}()
	}
}

// Close shuts the server down gracefully: it stops accepting, closes all
// live connections and waits for the connection handlers to finish.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.done)
	ln := s.ln
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()

	var err error
	if ln != nil {
		err = ln.Close()
	}
	s.wg.Wait()
	return err
}

// Serve is a convenience wrapper: it serves b on l with a fresh Server.
func Serve(l net.Listener, b Backend) error {
	return NewServer(b).Serve(l)
}

// serveConn processes one client connection with request pipelining:
//
//	reader goroutine --> reqCh (depth pipelineDepth) --> handler (this
//	goroutine) --> respCh --> writer goroutine (bufio, flushed when idle)
//
// The single handler goroutine preserves Kafka's required in-order
// responses per connection and avoids cross-request races in backends,
// while the decoupled reader removes the client->server request gap
// (clients such as franz-go keep several requests in flight) and the
// buffered writer coalesces small responses into one write syscall: it is
// flushed only when the response queue is momentarily empty.
//
// Teardown: any of {client EOF / malformed frame / write error / server
// Close} tears the connection down. The reader exits on read error or
// when the writer dies (writerGone); the handler exits when reqCh closes
// or on handler/writer error; the writer exits when respCh closes or on
// write error. serveConn returns only after all three are done, so no
// goroutines leak even on abrupt mid-pipeline disconnects.
func (s *Server) serveConn(conn net.Conn) {
	defer conn.Close()

	reqCh := make(chan []byte, pipelineDepth)
	respCh := make(chan []byte, pipelineDepth)
	readerGone := make(chan struct{}) // closed when the reader goroutine exits
	writerGone := make(chan struct{}) // closed when the writer goroutine exits

	// Reader: parse length-prefixed frames off a buffered conn and hand
	// the payloads (header+body, size stripped) to the handler in order.
	go func() {
		defer close(readerGone)
		defer close(reqCh)
		br := bufio.NewReaderSize(conn, connBufSize)
		sizeBuf := make([]byte, 4)
		for {
			if _, err := io.ReadFull(br, sizeBuf); err != nil {
				return // client went away (or Close tore the conn down)
			}
			size := int32(binary.BigEndian.Uint32(sizeBuf))
			if size <= 0 || size > maxFrameSize {
				return
			}
			// A fresh buffer per request: it is handed to the handler
			// (and possibly retained by a BatchBackend) and never
			// reused by the bridge.
			payload := make([]byte, size)
			if _, err := io.ReadFull(br, payload); err != nil {
				return
			}
			select {
			case reqCh <- payload:
			case <-writerGone:
				return
			case <-s.done:
				return
			}
		}
	}()

	// Writer: frame and write responses in arrival (= request) order.
	// Flush only when the queue is drained, so a burst of pipelined
	// responses shares one syscall.
	go func() {
		defer close(writerGone)
		bw := bufio.NewWriterSize(conn, connBufSize)
		sizeBuf := make([]byte, 4)
		for resp := range respCh {
			binary.BigEndian.PutUint32(sizeBuf, uint32(len(resp)))
			if _, err := bw.Write(sizeBuf); err != nil {
				return
			}
			if _, err := bw.Write(resp); err != nil {
				return
			}
			if len(respCh) == 0 {
				if err := bw.Flush(); err != nil {
					return
				}
			}
		}
		bw.Flush()
	}()

	// Handler: strictly serial, strictly in request order. readerGone
	// doubles as a per-connection cancel signal so fetch long-polls
	// abort promptly once the client is gone.
handle:
	for payload := range reqCh {
		resp, err := s.handleRequest(payload, readerGone)
		if err != nil {
			// Unparseable request or unsupported API: drop the
			// connection, like Kafka does for malformed frames.
			break handle
		}
		select {
		case respCh <- resp:
		case <-writerGone:
			break handle
		}
	}

	// Orderly teardown: let the writer drain queued responses, then
	// unblock and reap the reader.
	close(respCh)
	<-writerGone
	conn.Close() // unblocks a reader stuck in ReadFull
	for range reqCh {
		// Discard requests the handler never took, so a reader blocked
		// on a full reqCh can exit.
	}
	<-readerGone
}

// nextProducerID hands out synthetic producer ids for InitProducerId.
func (s *Server) nextProducerID() int64 {
	s.producerIDMu.Lock()
	defer s.producerIDMu.Unlock()
	s.producerID++
	return s.producerID
}
