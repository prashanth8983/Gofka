package client

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"io"
	mrand "math/rand"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/compression"
	"google.golang.org/protobuf/proto"
)

// Producer represents a Gofka producer client.
//
// Every producer session carries a unique producer ID and per-partition
// sequence numbers, so broker-side deduplication makes retries safe
// (idempotent delivery). Sends to the same partition are serialized
// (max-in-flight of one per partition), which preserves ordering under
// retries.
type Producer struct {
	mu            sync.RWMutex
	clusterClient *ClusterClient
	leaderConns   map[string]net.Conn // partitionKey -> connection
	ctx           context.Context
	cancel        context.CancelFunc

	// Idempotence state
	producerID string
	sequences  map[string]int64       // topic-partition -> next sequence
	partLocks  map[string]*sync.Mutex // topic-partition -> in-flight lock

	// rrCounter drives round-robin partitioning for keyless messages.
	rrCounter uint64

	// Cached metadata
	topicPartitions map[string]int32 // topic -> partition count
	metadataAt      map[string]time.Time
	metadataTTL     time.Duration

	// Configuration
	acks        int
	timeout     time.Duration
	retries     int
	compression string
	sec         *SecurityConfig
}

// ProducerConfig holds configuration for a producer.
type ProducerConfig struct {
	Acks        int // 0, 1, or -1 (all ISR)
	Timeout     time.Duration
	Retries     int
	Compression string
	// MetadataTTL bounds how long cached partition counts are trusted; an
	// expired entry is refreshed before the next send. Zero means 5 minutes.
	MetadataTTL time.Duration
	// Security configures TLS/SASL for the producer's direct connections to
	// partition leaders. Nil inherits the ClusterClient's SecurityConfig.
	Security *SecurityConfig
}

// normalizeCompression maps a ProducerConfig.Compression string to a
// supported codec name. "" and "none" mean no compression; an unknown
// string is treated as "none" rather than failing (NewProducer cannot
// return an error).
func normalizeCompression(name string) string {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "gzip":
		return "gzip"
	case "snappy":
		return "snappy"
	case "lz4":
		return "lz4"
	case "", "none":
		return "none"
	default:
		// Unknown codec: disable compression rather than fail the producer.
		return "none"
	}
}

// compressionCodecID maps a normalized codec name to its wire/attrs codec ID
// (0=none, 1=gzip, 2=snappy, 3=lz4).
func compressionCodecID(name string) int32 {
	switch name {
	case "gzip":
		return int32(compression.Gzip)
	case "snappy":
		return int32(compression.Snappy)
	case "lz4":
		return int32(compression.LZ4)
	default:
		return int32(compression.None)
	}
}

// compressBatch compresses every value with the named codec and decides
// whether compression is worth it for the request as a whole. ProduceRequest
// carries a single codec for all messages, so the smaller-only rule is
// applied per request: if the total compressed size is not smaller than the
// total original size (or the codec is "none"/unknown, or any compression
// fails), the original values are returned with codec 0.
func compressBatch(codecName string, values [][]byte) (int32, [][]byte) {
	codec := compressionCodecID(normalizeCompression(codecName))
	if codec == int32(compression.None) || len(values) == 0 {
		return int32(compression.None), values
	}

	compressor, err := compression.NewCompressor(compression.CompressionType(codec))
	if err != nil {
		return int32(compression.None), values
	}

	compressed := make([][]byte, len(values))
	var originalTotal, compressedTotal int
	for i, v := range values {
		out, err := compressor.Compress(v)
		if err != nil {
			return int32(compression.None), values
		}
		compressed[i] = out
		originalTotal += len(v)
		compressedTotal += len(out)
	}
	if compressedTotal >= originalTotal {
		// Compression didn't help (e.g. small or incompressible payloads):
		// send the originals uncompressed.
		return int32(compression.None), values
	}
	return codec, compressed
}

// newProducerID generates a random session-unique producer ID.
func newProducerID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("pid-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// NewProducer creates a new Producer instance.
func NewProducer(clusterClient *ClusterClient, config *ProducerConfig) *Producer {
	if config == nil {
		config = &ProducerConfig{
			Acks:        1,
			Timeout:     30 * time.Second,
			Retries:     3,
			Compression: "none",
		}
	}
	if config.MetadataTTL <= 0 {
		config.MetadataTTL = 5 * time.Minute
	}
	sec := config.Security
	if sec == nil && clusterClient != nil {
		sec = clusterClient.Security()
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Producer{
		clusterClient:   clusterClient,
		ctx:             ctx,
		cancel:          cancel,
		leaderConns:     make(map[string]net.Conn),
		producerID:      newProducerID(),
		sequences:       make(map[string]int64),
		partLocks:       make(map[string]*sync.Mutex),
		topicPartitions: make(map[string]int32),
		metadataAt:      make(map[string]time.Time),
		metadataTTL:     config.MetadataTTL,
		acks:            config.Acks,
		timeout:         config.Timeout,
		retries:         config.Retries,
		compression:     normalizeCompression(config.Compression),
		sec:             sec,
	}
}

// Close closes all producer connections.
func (p *Producer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.cancel()
	for key, conn := range p.leaderConns {
		conn.Close()
		delete(p.leaderConns, key)
	}
	return nil
}

// partitionFor selects a partition: keyed messages hash consistently,
// keyless messages round-robin across all partitions.
func (p *Producer) partitionFor(key []byte, numPartitions int32) int32 {
	if numPartitions <= 1 {
		return 0
	}
	if key == nil {
		n := atomic.AddUint64(&p.rrCounter, 1)
		return int32(n % uint64(numPartitions))
	}
	h := fnv.New32a()
	h.Write(key)
	return int32(h.Sum32() % uint32(numPartitions))
}

// refreshMetadata fetches topic metadata and caches partition counts.
func (p *Producer) refreshMetadata(topic string) error {
	metadataResp, err := p.clusterClient.GetMetadata([]string{topic})
	if err != nil {
		return fmt.Errorf("failed to get metadata: %w", err)
	}

	for _, t := range metadataResp.Topics {
		if t.Name == topic {
			p.mu.Lock()
			p.topicPartitions[topic] = t.NumPartitions
			p.metadataAt[topic] = time.Now()
			p.mu.Unlock()
			return nil
		}
	}

	return fmt.Errorf("topic %s not found in metadata", topic)
}

// partitionCount returns the (possibly cached) partition count for a topic,
// refreshing the cache when missing or expired.
func (p *Producer) partitionCount(topic string) (int32, error) {
	p.mu.RLock()
	numPartitions, cached := p.topicPartitions[topic]
	fetchedAt := p.metadataAt[topic]
	p.mu.RUnlock()

	if cached && time.Since(fetchedAt) < p.metadataTTL {
		return numPartitions, nil
	}
	if err := p.refreshMetadata(topic); err != nil {
		if cached {
			return numPartitions, nil // stale beats unavailable
		}
		if !strings.Contains(err.Error(), "not found") {
			return 0, err
		}
		// Unknown topic: create it (idempotent on the broker) and re-fetch.
		if _, cerr := p.clusterClient.CreateTopic(topic, 1, 1); cerr != nil {
			return 0, fmt.Errorf("topic %s does not exist and creation failed: %w", topic, cerr)
		}
		if err := p.refreshMetadata(topic); err != nil {
			return 0, err
		}
	}
	p.mu.RLock()
	numPartitions = p.topicPartitions[topic]
	p.mu.RUnlock()
	return numPartitions, nil
}

// getLeaderConn returns a connection to the leader for a given topic/partition.
func (p *Producer) getLeaderConn(topic string, partition int32) (net.Conn, error) {
	connKey := fmt.Sprintf("%s-%d", topic, partition)

	p.mu.RLock()
	conn, exists := p.leaderConns[connKey]
	p.mu.RUnlock()

	if exists {
		return conn, nil
	}

	// Get metadata to find the leader
	metadataResp, err := p.clusterClient.GetMetadata([]string{topic})
	if err != nil {
		return nil, fmt.Errorf("failed to get metadata: %w", err)
	}

	var leaderAddr string
	for _, t := range metadataResp.Topics {
		if t.Name == topic {
			for _, part := range t.Partitions {
				if part.Id == partition {
					for _, b := range metadataResp.Brokers {
						if b.Id == part.Leader {
							leaderAddr = b.Addr
							break
						}
					}
					break
				}
			}
			break
		}
	}

	if leaderAddr == "" {
		return nil, fmt.Errorf("leader not found for %s partition %d", topic, partition)
	}

	newConn, err := dialBroker(leaderAddr, p.timeout, p.sec)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to leader %s: %w", leaderAddr, err)
	}

	p.mu.Lock()
	if existing, ok := p.leaderConns[connKey]; ok {
		p.mu.Unlock()
		newConn.Close()
		return existing, nil
	}
	p.leaderConns[connKey] = newConn
	p.mu.Unlock()

	return newConn, nil
}

// dropConn removes a cached connection, forcing reconnection on next use.
func (p *Producer) dropConn(topic string, partition int32) {
	connKey := fmt.Sprintf("%s-%d", topic, partition)
	p.mu.Lock()
	if conn, ok := p.leaderConns[connKey]; ok {
		conn.Close()
		delete(p.leaderConns, connKey)
	}
	p.mu.Unlock()
}

// partitionLock returns the in-flight lock for a partition.
func (p *Producer) partitionLock(topic string, partition int32) *sync.Mutex {
	key := fmt.Sprintf("%s-%d", topic, partition)
	p.mu.Lock()
	defer p.mu.Unlock()
	l, ok := p.partLocks[key]
	if !ok {
		l = &sync.Mutex{}
		p.partLocks[key] = l
	}
	return l
}

// backoff sleeps with exponential backoff and jitter before retry attempt n
// (0-based). Aborts early if the producer is closed.
func (p *Producer) backoff(attempt int) {
	base := 100 * time.Millisecond << uint(attempt)
	if base > 5*time.Second {
		base = 5 * time.Second
	}
	jitter := time.Duration(mrand.Int63n(int64(base) / 2))
	select {
	case <-time.After(base/2 + jitter):
	case <-p.ctx.Done():
	}
}

// sendProduce sends a produce request on an existing connection. When the
// producer is configured with a compression codec, message values are
// compressed client-side and the codec is carried in the request; the broker
// stores the compressed bytes and decompresses when serving consumers. If
// compressing the batch would not shrink it, it is sent uncompressed.
func (p *Producer) sendProduce(conn net.Conn, topic string, partition int32, messages [][]byte, baseSequence int64) (int64, error) {
	codec, payload := compressBatch(p.compression, messages)
	req := &gofkav1.Request{
		Value: &gofkav1.Request_ProduceRequest{
			ProduceRequest: &gofkav1.ProduceRequest{
				Topic:            topic,
				Partition:        partition,
				Messages:         payload,
				Acks:             int32(p.acks),
				TimeoutMs:        int32(p.timeout / time.Millisecond),
				ProducerId:       p.producerID,
				BaseSequence:     baseSequence,
				CompressionCodec: codec,
			},
		},
	}

	reqBuf, err := proto.Marshal(req)
	if err != nil {
		return 0, fmt.Errorf("failed to marshal request: %w", err)
	}

	conn.SetWriteDeadline(time.Now().Add(p.timeout))

	if err := binary.Write(conn, binary.BigEndian, uint32(len(reqBuf))); err != nil {
		return 0, fmt.Errorf("failed to write request length: %w", err)
	}

	if _, err := conn.Write(reqBuf); err != nil {
		return 0, fmt.Errorf("failed to write request: %w", err)
	}

	conn.SetReadDeadline(time.Now().Add(p.timeout))

	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, lenBuf); err != nil {
		return 0, fmt.Errorf("failed to read response length: %w", err)
	}
	msgLen := binary.BigEndian.Uint32(lenBuf)

	respBuf := make([]byte, msgLen)
	if _, err := io.ReadFull(conn, respBuf); err != nil {
		return 0, fmt.Errorf("failed to read response: %w", err)
	}

	resp := &gofkav1.Response{}
	if err := proto.Unmarshal(respBuf, resp); err != nil {
		return 0, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	produceResp, ok := resp.Value.(*gofkav1.Response_ProduceResponse)
	if !ok {
		return 0, fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if produceResp.ProduceResponse.Error != "" {
		return 0, fmt.Errorf("broker error: %s", produceResp.ProduceResponse.Error)
	}

	return produceResp.ProduceResponse.Offset, nil
}

// produceToPartition sends a batch to one partition with retries, backoff,
// and metadata refresh on leadership errors. The per-partition lock keeps a
// single request in flight, so the broker sees strictly ordered sequences.
func (p *Producer) produceToPartition(topic string, partition int32, messages [][]byte) (int64, error) {
	lock := p.partitionLock(topic, partition)
	lock.Lock()
	defer lock.Unlock()

	tp := fmt.Sprintf("%s-%d", topic, partition)
	p.mu.Lock()
	baseSequence := p.sequences[tp]
	p.mu.Unlock()

	var lastErr error
	for attempt := 0; attempt <= p.retries; attempt++ {
		if attempt > 0 {
			p.backoff(attempt - 1)
		}

		conn, err := p.getLeaderConn(topic, partition)
		if err != nil {
			lastErr = err
			p.dropConn(topic, partition)
			continue
		}

		offset, err := p.sendProduce(conn, topic, partition, messages, baseSequence)
		if err != nil {
			lastErr = err
			p.dropConn(topic, partition)
			if strings.Contains(err.Error(), "not leader") {
				// Leadership moved — refresh and retry against the new leader.
				_ = p.refreshMetadata(topic)
			}
			continue
		}

		p.mu.Lock()
		p.sequences[tp] = baseSequence + int64(len(messages))
		p.mu.Unlock()
		return offset, nil
	}

	return 0, fmt.Errorf("produce failed after %d retries: %w", p.retries, lastErr)
}

// Produce sends a single message to a Gofka topic, automatically selecting
// a partition. Returns the assigned offset.
func (p *Producer) Produce(topic string, message []byte) (int64, error) {
	return p.ProduceWithKey(topic, nil, message)
}

// ProduceWithKey sends a message with an explicit key for partition routing.
func (p *Producer) ProduceWithKey(topic string, key, value []byte) (int64, error) {
	numPartitions, err := p.partitionCount(topic)
	if err != nil {
		return 0, err
	}
	partition := p.partitionFor(key, numPartitions)
	return p.produceToPartition(topic, partition, [][]byte{value})
}

// ProduceToPartition sends a message to an explicit partition.
func (p *Producer) ProduceToPartition(topic string, partition int32, value []byte) (int64, error) {
	return p.produceToPartition(topic, partition, [][]byte{value})
}

// ProduceBatch sends multiple messages to a topic in a single request.
// All messages go to one round-robin-selected partition.
func (p *Producer) ProduceBatch(topic string, messages [][]byte) (int64, error) {
	numPartitions, err := p.partitionCount(topic)
	if err != nil {
		return 0, err
	}
	partition := p.partitionFor(nil, numPartitions)
	return p.produceToPartition(topic, partition, messages)
}
