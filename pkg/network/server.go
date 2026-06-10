package network

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/metrics"
	"github.com/prashanth8983/gofka/pkg/security"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// apiKeyName maps API key numbers to human-readable names
var apiKeyName = map[uint16]string{
	0: "Produce", 1: "Fetch", 3: "Metadata",
	8: "OffsetCommit", 9: "OffsetFetch", 10: "FindCoordinator",
	11: "JoinGroup", 12: "Heartbeat", 13: "LeaveGroup",
	14: "SyncGroup", 15: "DescribeGroups", 16: "ListGroups",
}

// BinaryProtocolHandler handles binary protocol requests
type BinaryProtocolHandler interface {
	HandleRequest(reader io.Reader, writer io.Writer) error
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// OffsetManager defines offset management operations for the server
type OffsetManager interface {
	CommitOffset(groupID, topic string, partition int32, offset int64, metadata string) error
	FetchOffset(groupID, topic string, partition int32) (int64, error)
}

// ConsumerGroupCoordinator defines consumer group operations for the server
type ConsumerGroupCoordinator interface {
	JoinGroup(groupID, memberID, clientID, clientHost string, sessionTimeout int32, subscriptions []string) (ConsumerGroupResult, error)
	SyncGroup(groupID, memberID string, generation int32) (ConsumerGroupResult, error)
	Heartbeat(groupID, memberID string, generation int32) error
	LeaveGroup(groupID, memberID string) error
}

// ConsumerGroupResult represents the result of a group operation
type ConsumerGroupResult interface {
	GetGroupID() string
	GetGeneration() int32
	GetLeaderID() string
	GetAssignments() map[string][]int32
}

// Broker interface for message handling
type Broker interface {
	ProduceMessage(topic string, message []byte) (int64, error)
	// ProduceFull is the complete produce path: partition targeting, acks
	// semantics, and idempotent-producer deduplication.
	ProduceFull(topic string, partition int32, message []byte, acks, timeoutMs int32, producerID string, sequence int64) (int64, error)
	// ProduceRecord is ProduceFull with a record key (drives log compaction).
	ProduceRecord(topic string, partition int32, key, message []byte, acks, timeoutMs int32, producerID string, sequence int64) (int64, error)
	// ProduceRecordCompressed is ProduceRecord for a message value the
	// producer already compressed with codec (0=none, 1=gzip, 2=snappy,
	// 3=lz4); the broker stores the compressed bytes and decompresses when
	// serving consumers.
	ProduceRecordCompressed(topic string, partition int32, key, message []byte, codec, acks, timeoutMs int32, producerID string, sequence int64) (int64, error)
	// ProduceTxnRecord is ProduceRecordCompressed for a record produced
	// inside a transaction: transactionalID names the transaction (and is
	// the producer id for sequence dedup), producerEpoch fences zombie
	// producers.
	ProduceTxnRecord(topic string, partition int32, key, message []byte, codec, acks, timeoutMs int32, transactionalID string, producerEpoch int32, sequence int64) (int64, error)
	ConsumeMessage(topic string, partition int32, offset int64) ([]byte, error)
	// ConsumeBatch reads committed messages (never past the high-watermark)
	// and returns them with the partition's HW.
	ConsumeBatch(topic string, partition int32, offset int64, maxBytes int64) ([][]byte, int64, error)
	// ConsumeBatchIsolation is ConsumeBatch with an isolation level: under
	// read_committed only records of committed transactions (capped at the
	// last stable offset) are returned. Also returns the partition's LSO.
	ConsumeBatchIsolation(topic string, partition int32, offset int64, maxBytes int64, readCommitted bool) ([][]byte, int64, int64, error)
	// ConsumeBatchIsolationNext is ConsumeBatchIsolation that additionally
	// returns the offset the consumer should resume from. It can exceed
	// offset + len(messages) because transaction control records and (under
	// read_committed) aborted records are filtered out of the batch but
	// still occupy offsets.
	ConsumeBatchIsolationNext(topic string, partition int32, offset int64, maxBytes int64, readCommitted bool) ([][]byte, int64, int64, int64, error)
	// Transactions: InitProducerID starts/resumes a producer session,
	// AddPartitionsToTxn registers partitions, TxnOffsetCommit stages a
	// consumer-offset commit, EndTxn commits or aborts. All four route to
	// the transactional id's coordinator broker.
	InitProducerID(transactionalID string, timeoutMs int32) (producerID string, producerEpoch int32, err error)
	AddPartitionsToTxn(transactionalID, producerID string, producerEpoch int32, topic string, partitions []int32) error
	TxnOffsetCommit(transactionalID, producerID string, producerEpoch int32, groupID, topic string, partition int32, offset int64) error
	EndTxn(transactionalID, producerID string, producerEpoch int32, committed bool) error
	GetTopics() []string
	// FindCoordinator returns the ID and address of the broker coordinating
	// the given consumer group.
	FindCoordinator(groupID string) (coordinatorID string, coordinatorAddr string, err error)
	GetBrokers() []BrokerMetadata
	GetPartitions(topicName string) []PartitionMetadata
	CreateTopic(name string, partitions int32) error
	// CreateTopicWithConfig creates a topic with an explicit replication
	// factor and per-topic config overrides (validated broker-side).
	CreateTopicWithConfig(name string, partitions, replicationFactor int32, config map[string]string) error
	// DeleteTopic removes a topic cluster-wide (routed through the
	// controller) and cleans up local partition logs.
	DeleteTopic(name string) error
	GetBinaryProtocolHandler() BinaryProtocolHandler
	GetOffsetManagerForNetwork() OffsetManager
	GetConsumerGroupCoordinatorForNetwork() ConsumerGroupCoordinator
}

// BrokerMetadata represents broker metadata for the interface
type BrokerMetadata struct {
	ID   string
	Addr string
	// Rack is the broker's failure domain (datacenter rack, AZ). Empty when
	// the broker was started without a rack.
	Rack string
}

// PartitionMetadata represents partition metadata for the interface
type PartitionMetadata struct {
	ID                int32
	Leader            string
	Replicas          []string
	ISR               []string
	LeaderEpoch       int32
	NumPartitions     int32
	ReplicationFactor int32
}

// ServerConfig holds tunables for the network server.
type ServerConfig struct {
	// MaxConnections bounds concurrent client connections; further accepts
	// are immediately closed. Zero means the default (1024).
	MaxConnections int
	// TLS, when non-nil, makes the server accept only TLS connections.
	TLS *tls.Config
	// Auth, when non-nil, requires SASL (PLAIN or SCRAM-SHA-256)
	// authentication as the first request on every connection and enforces
	// per-user ACLs.
	Auth *security.Authenticator
	// ProduceByteRate caps produced bytes/sec per principal (0 = unlimited).
	ProduceByteRate int64
	// FetchByteRate caps fetched bytes/sec per principal (0 = unlimited).
	FetchByteRate int64
}

// connState carries per-connection authentication state.
type connState struct {
	authenticated bool
	username      string
	// scram holds an in-progress SCRAM-SHA-256 conversation between SASL
	// round 1 (client-first/server-first) and round 2 (client-final).
	scram *security.ScramServer
}

// Server handles network connections and message routing
type Server struct {
	broker   Broker
	port     int
	config   ServerConfig
	listener net.Listener
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	// connSem is a counting semaphore bounding concurrent connections.
	connSem chan struct{}

	// quotas applies per-principal produce/fetch byte-rate throttling.
	quotas *quotaManager
}

// NewServer creates a new network server
func NewServer(broker Broker, port int) *Server {
	return NewServerWithConfig(broker, port, ServerConfig{})
}

// NewServerWithConfig creates a network server with explicit configuration.
func NewServerWithConfig(broker Broker, port int, config ServerConfig) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	if config.MaxConnections <= 0 {
		config.MaxConnections = 1024
	}
	return &Server{
		broker:  broker,
		port:    port,
		config:  config,
		ctx:     ctx,
		cancel:  cancel,
		connSem: make(chan struct{}, config.MaxConnections),
		quotas: newQuotaManager(quotaConfig{
			ProduceBytesPerSec: config.ProduceByteRate,
			FetchBytesPerSec:   config.FetchByteRate,
		}),
	}
}

// Start starts the server.
func (s *Server) Start() error {
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		return fmt.Errorf("failed to create listener: %w", err)
	}
	if s.config.TLS != nil {
		listener = tls.NewListener(listener, s.config.TLS)
		logger.Info("Client listener using TLS", zap.Int("port", s.port))
	}
	s.listener = listener

	s.wg.Add(1)
	go s.acceptLoop()
	return nil
}

// Stop stops the server.
func (s *Server) Stop() error {
	s.cancel()
	if s.listener != nil {
		s.listener.Close()
	}
	s.wg.Wait()
	return nil
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
			conn, err := s.listener.Accept()
			if err != nil {
				select {
				case <-s.ctx.Done():
					return
				default:
					continue
				}
			}

			// Enforce the connection limit without blocking the accept loop.
			select {
			case s.connSem <- struct{}{}:
			default:
				logger.Warn("Connection limit reached, rejecting connection",
					zap.String("remote", conn.RemoteAddr().String()),
					zap.Int("limit", s.config.MaxConnections))
				conn.Close()
				continue
			}

			metrics.ConnectionsAccepted.Inc()
			metrics.ActiveConnections.Inc()
			s.wg.Add(1)
			go s.handleConnection(conn)
		}
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	defer func() {
		// A panic in a request handler must not take down the broker; it
		// only terminates this connection.
		if r := recover(); r != nil {
			logger.Error("Panic in connection handler",
				zap.Any("panic", r),
				zap.String("remote", conn.RemoteAddr().String()))
		}
		conn.Close()
		<-s.connSem
		metrics.ActiveConnections.Dec()
		metrics.ConnectionsClosed.Inc()
		s.wg.Done()
	}()

	state := &connState{}

	// Handle connection without peeking - directly process messages
	for {
		// Read message length (4 bytes)
		lenBuf := make([]byte, 4)
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		if _, err := io.ReadFull(conn, lenBuf); err != nil {
			if err == io.EOF {
				return // Connection closed
			}
			// Ignore timeouts and continue
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			return
		}

		msgLen := binary.BigEndian.Uint32(lenBuf)

		// Validate message length
		if msgLen == 0 || msgLen > 100*1024*1024 { // Max 100MB
			logger.Warn("Invalid message length", zap.Uint32("length", msgLen))
			return
		}

		// Read the complete message
		msgBuf := make([]byte, msgLen)
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		if _, err := io.ReadFull(conn, msgBuf); err != nil {
			logger.Debug("Failed to read message", zap.Error(err))
			return
		}

		// Process the message
		s.processGofkaMessage(conn, msgBuf, state)
	}
}

// isKafkaProtocol detects if the message follows Kafka protocol
func (s *Server) isKafkaProtocol(peekBuf []byte) bool {
	// Kafka protocol: first 4 bytes are message size (big endian)
	// The size should be reasonable (not too large)
	messageSize := binary.BigEndian.Uint32(peekBuf[:4])
	return messageSize > 0 && messageSize < 100*1024*1024 // Max 100MB
}

// handleKafkaConnection handles Kafka protocol connections
func (s *Server) handleKafkaConnection(conn net.Conn, peekBuf []byte) {
	logger.Debug("Handling Kafka protocol connection", zap.String("remote", conn.RemoteAddr().String()))

	// Create a buffer that includes the peeked bytes
	buf := make([]byte, 0, 1024)
	buf = append(buf, peekBuf...)

	// Read any remaining data
	tempBuf := make([]byte, 1024)
	for {
		n, err := conn.Read(tempBuf)
		if err != nil {
			if err == io.EOF {
				break
			}
			logger.Debug("Error reading Kafka request", zap.Error(err))
			return
		}
		buf = append(buf, tempBuf[:n]...)

		// Check if we have a complete message
		if len(buf) >= 4 {
			messageSize := int(binary.BigEndian.Uint32(buf[:4]))
			if len(buf) >= messageSize+4 {
				break // We have a complete message
			}
		}
	}

	// For now, just acknowledge that we received a Kafka protocol message
	// TODO: Implement full Kafka protocol handling
	logger.Debug("Received Kafka protocol message", zap.Int("size", len(buf)))

	// Send a simple acknowledgment
	response := fmt.Sprintf("Kafka protocol message received (%d bytes)\n", len(buf))
	conn.Write([]byte(response))
}

// Removed handleGofkaConnection - no longer needed after simplification

func (s *Server) processGofkaMessage(conn net.Conn, msgBuf []byte, state *connState) {
	// Authentication gate: when SASL is enabled, nothing but a successful
	// SaslAuthenticate may pass on an unauthenticated connection — including
	// binary-protocol traffic.
	if s.config.Auth != nil && !state.authenticated {
		req := &gofkav1.Request{}
		if err := proto.Unmarshal(msgBuf, req); err != nil {
			s.sendErrorResponse(conn, "authentication required")
			return
		}
		saslReq, ok := req.Value.(*gofkav1.Request_SaslAuthenticateRequest)
		if !ok {
			s.writeResponse(conn, &gofkav1.Response{
				Value: &gofkav1.Response_SaslAuthenticateResponse{
					SaslAuthenticateResponse: &gofkav1.SaslAuthenticateResponse{
						Success: false,
						Error:   "authentication required",
					},
				},
			})
			conn.Close()
			return
		}
		s.handleSaslAuthenticate(conn, saslReq.SaslAuthenticateRequest, state)
		return
	}

	// Try binary protocol first (for Python/Go clients)
	if s.tryBinaryProtocol(conn, msgBuf) {
		return
	}

	// Fall back to protobuf protocol
	req := &gofkav1.Request{}
	if err := proto.Unmarshal(msgBuf, req); err != nil {
		logger.Warn("Failed to unmarshal protobuf request", zap.Error(err))
		s.sendErrorResponse(conn, "Invalid request format")
		return
	}

	if saslReq, ok := req.Value.(*gofkav1.Request_SaslAuthenticateRequest); ok {
		// Re-authentication (or auth without SASL enabled) is always allowed.
		s.handleSaslAuthenticate(conn, saslReq.SaslAuthenticateRequest, state)
		return
	}

	if err := s.authorize(req, state); err != nil {
		logger.Warn("Request denied", zap.String("user", state.username), zap.Error(err))
		s.sendErrorResponse(conn, err.Error())
		return
	}

	// Produce quota: count incoming bytes before handling.
	principal := quotaPrincipal(conn, state)
	var throttleDelay time.Duration
	if pr, ok := req.Value.(*gofkav1.Request_ProduceRequest); ok {
		throttleDelay = s.quotas.throttle(principal, produceRequestBytes(pr.ProduceRequest), true)
	}

	// Handle the request
	resp, err := s.handleRequest(req)
	if err != nil {
		logger.Error("Failed to handle request", zap.Error(err))
		s.sendErrorResponse(conn, fmt.Sprintf("Request handling error: %v", err))
		return
	}

	// Fetch quota: count returned bytes after handling, delay before writing.
	if cr, ok := resp.Value.(*gofkav1.Response_ConsumeResponse); ok {
		throttleDelay += s.quotas.throttle(principal, consumeResponseBytes(cr.ConsumeResponse), false)
	}
	if throttleDelay > 0 {
		const maxThrottle = 5 * time.Second
		if throttleDelay > maxThrottle {
			throttleDelay = maxThrottle
		}
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(throttleDelay):
		}
	}

	s.writeResponse(conn, resp)
}

// quotaPrincipal identifies the quota bucket for a connection: the
// authenticated username when present, otherwise the remote IP without port.
func quotaPrincipal(conn net.Conn, state *connState) string {
	if state.username != "" {
		return state.username
	}
	addr := conn.RemoteAddr().String()
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

// produceRequestBytes sums the payload sizes carried by a produce request.
func produceRequestBytes(req *gofkav1.ProduceRequest) int64 {
	var n int64
	for _, rec := range req.Records {
		n += int64(len(rec.Value))
	}
	for _, msg := range req.Messages {
		n += int64(len(msg))
	}
	return n
}

// consumeResponseBytes sums the message sizes returned by a consume response.
func consumeResponseBytes(resp *gofkav1.ConsumeResponse) int64 {
	var n int64
	for _, m := range resp.Messages {
		n += int64(len(m))
	}
	return n
}

// handleSaslAuthenticate verifies SASL credentials for a connection.
// Mechanism "" or "PLAIN" is single-round PLAIN; "SCRAM-SHA-256" runs the
// two-round RFC 5802 conversation (server-first challenge, then verify).
func (s *Server) handleSaslAuthenticate(conn net.Conn, req *gofkav1.SaslAuthenticateRequest, state *connState) {
	if s.config.Auth != nil && (req.Mechanism == "SCRAM-SHA-256" || state.scram != nil) {
		s.handleScramAuthenticate(conn, req, state)
		return
	}

	resp := &gofkav1.SaslAuthenticateResponse{}
	switch {
	case s.config.Auth == nil:
		resp.Success = true // authentication not required
	case req.Mechanism != "" && req.Mechanism != "PLAIN":
		resp.Error = fmt.Sprintf("unsupported SASL mechanism %q", req.Mechanism)
	case s.config.Auth.Authenticate(req.Username, req.Password):
		state.authenticated = true
		state.username = req.Username
		resp.Success = true
		logger.Info("Client authenticated",
			zap.String("user", req.Username),
			zap.String("remote", conn.RemoteAddr().String()))
	default:
		resp.Error = "invalid credentials"
		logger.Warn("Authentication failed",
			zap.String("user", req.Username),
			zap.String("remote", conn.RemoteAddr().String()))
	}

	s.writeResponse(conn, &gofkav1.Response{
		Value: &gofkav1.Response_SaslAuthenticateResponse{SaslAuthenticateResponse: resp},
	})
	if s.config.Auth != nil && !resp.Success {
		conn.Close()
	}
}

// handleScramAuthenticate drives one round of a SCRAM-SHA-256 conversation.
// Round 1 (no conversation in progress) consumes the client-first-message and
// replies with a challenge carrying the server-first-message; round 2
// verifies the client-final-message and completes authentication. Any failure
// gets a deliberately generic error and closes the connection, like failed
// PLAIN auth.
func (s *Server) handleScramAuthenticate(conn net.Conn, req *gofkav1.SaslAuthenticateRequest, state *connState) {
	writeSasl := func(resp *gofkav1.SaslAuthenticateResponse) {
		s.writeResponse(conn, &gofkav1.Response{
			Value: &gofkav1.Response_SaslAuthenticateResponse{SaslAuthenticateResponse: resp},
		})
	}
	fail := func(err error) {
		state.scram = nil
		logger.Warn("SCRAM authentication failed",
			zap.String("remote", conn.RemoteAddr().String()),
			zap.Error(err))
		writeSasl(&gofkav1.SaslAuthenticateResponse{
			Success: false,
			Error:   "authentication failed",
		})
		conn.Close()
	}

	if state.scram == nil {
		// Round 1: client-first-message -> server-first-message challenge.
		conv := security.NewScramConversation(s.config.Auth.LookupScram)
		serverFirst, err := conv.HandleClientFirst(req.AuthBytes)
		if err != nil {
			fail(err)
			return
		}
		state.scram = conv
		writeSasl(&gofkav1.SaslAuthenticateResponse{
			Success:   false,
			Challenge: true,
			AuthBytes: serverFirst,
		})
		return
	}

	// Round 2: client-final-message -> server-final-message. The conversation
	// is single-use; clear it regardless of outcome.
	conv := state.scram
	state.scram = nil
	serverFinal, username, err := conv.HandleClientFinal(req.AuthBytes)
	if err != nil {
		fail(err)
		return
	}
	state.authenticated = true
	state.username = username
	logger.Info("Client authenticated",
		zap.String("user", username),
		zap.String("mechanism", "SCRAM-SHA-256"),
		zap.String("remote", conn.RemoteAddr().String()))
	writeSasl(&gofkav1.SaslAuthenticateResponse{
		Success:   true,
		AuthBytes: serverFinal,
	})
}

// authorize enforces per-user ACLs when authentication is enabled.
func (s *Server) authorize(req *gofkav1.Request, state *connState) error {
	if s.config.Auth == nil {
		return nil
	}

	deny := func(op security.Operation, topic string) error {
		return fmt.Errorf("user %q not authorized for %s on %q", state.username, op, topic)
	}
	check := func(op security.Operation, topic string) error {
		if !s.config.Auth.Authorize(state.username, op, topic) {
			return deny(op, topic)
		}
		return nil
	}

	switch r := req.Value.(type) {
	case *gofkav1.Request_ProduceRequest:
		return check(security.OpProduce, r.ProduceRequest.Topic)
	case *gofkav1.Request_ConsumeRequest:
		return check(security.OpConsume, r.ConsumeRequest.Topic)
	case *gofkav1.Request_OffsetCommitRequest:
		return check(security.OpConsume, r.OffsetCommitRequest.Topic)
	case *gofkav1.Request_OffsetFetchRequest:
		return check(security.OpConsume, r.OffsetFetchRequest.Topic)
	case *gofkav1.Request_JoinGroupRequest:
		for _, topic := range r.JoinGroupRequest.Subscriptions {
			if err := check(security.OpConsume, topic); err != nil {
				return err
			}
		}
		return nil
	case *gofkav1.Request_CreateTopicRequest:
		return check(security.OpAdmin, r.CreateTopicRequest.TopicName)
	case *gofkav1.Request_DeleteTopicRequest:
		return check(security.OpAdmin, r.DeleteTopicRequest.TopicName)
	case *gofkav1.Request_AddPartitionsToTxnRequest:
		// Registering a partition in a transaction is produce-level on the
		// involved topic (admin is not required for transactions).
		return check(security.OpProduce, r.AddPartitionsToTxnRequest.Topic)
	default:
		// Heartbeat/SyncGroup/LeaveGroup carry no topic; membership was
		// already authorized at JoinGroup time. Metadata is world-readable.
		// InitProducerId/EndTxn/TxnOffsetCommit require authentication (the
		// connection gate) but no topic ACL: data access is checked at
		// produce time, where every transactional record passes the normal
		// OpProduce check on its topic.
		return nil
	}
}

// writeResponse marshals and writes one length-prefixed response.
func (s *Server) writeResponse(conn net.Conn, resp *gofkav1.Response) {
	respBuf, err := proto.Marshal(resp)
	if err != nil {
		logger.Error("Failed to marshal response", zap.Error(err))
		s.sendErrorResponse(conn, "Response serialization error")
		return
	}

	conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	if err := binary.Write(conn, binary.BigEndian, uint32(len(respBuf))); err != nil {
		logger.Debug("Failed to write response length", zap.Error(err))
		return
	}
	if _, err := conn.Write(respBuf); err != nil {
		logger.Debug("Failed to write response", zap.Error(err))
		return
	}
}

// tryBinaryProtocol attempts to handle the message using binary protocol handlers
func (s *Server) tryBinaryProtocol(conn net.Conn, msgBuf []byte) bool {
	// Check if this looks like a binary protocol message
	// Binary protocol starts with: api_key (2 bytes) + api_version (2 bytes)
	if len(msgBuf) < 4 {
		return false
	}

	// Check if API key is in valid range (0-50 to be safe)
	apiKey := binary.BigEndian.Uint16(msgBuf[0:2])
	if apiKey > 50 {
		return false // Not a valid API key, probably protobuf
	}

	// Get binary protocol handler from broker
	handler := s.broker.GetBinaryProtocolHandler()
	if handler == nil {
		return false
	}

	name := apiKeyName[apiKey]
	if name == "" {
		name = fmt.Sprintf("Unknown(%d)", apiKey)
	}
	logger.Debug("Request", zap.String("api", name), zap.Int("size", len(msgBuf)))

	// The protocol handler expects to read the size first, but we already consumed it.
	// Prepend the size to msgBuf so the handler can read it.
	fullMsg := make([]byte, 4+len(msgBuf))
	binary.BigEndian.PutUint32(fullMsg[0:4], uint32(len(msgBuf)))
	copy(fullMsg[4:], msgBuf)

	reader := bytes.NewReader(fullMsg)
	writer := &bytes.Buffer{}

	if err := handler.HandleRequest(reader, writer); err != nil {
		logger.Error("Binary protocol handler error", zap.String("api", name), zap.Error(err))
		conn.Close()
		return true
	}

	// Write response back to connection
	responseBytes := writer.Bytes()

	conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
	if _, err := conn.Write(responseBytes); err != nil {
		logger.Warn("Failed to write response", zap.String("api", name), zap.Error(err))
	}

	return true
}

func (s *Server) sendErrorResponse(conn net.Conn, message string) {
	logger.Warn("Sending error response", zap.String("message", message))
	conn.SetWriteDeadline(time.Now().Add(1 * time.Second))
	conn.Close()
}

func (s *Server) handleRequest(req *gofkav1.Request) (*gofkav1.Response, error) {
	switch r := req.Value.(type) {
	case *gofkav1.Request_ProduceRequest:
		return s.handleProduceRequest(r.ProduceRequest)
	case *gofkav1.Request_ConsumeRequest:
		return s.handleConsumeRequest(r.ConsumeRequest)
	case *gofkav1.Request_MetadataRequest:
		return s.handleMetadataRequest(r.MetadataRequest)
	case *gofkav1.Request_FindCoordinatorRequest:
		return s.handleFindCoordinatorRequest(r.FindCoordinatorRequest)
	case *gofkav1.Request_CreateTopicRequest:
		return s.handleCreateTopicRequest(r.CreateTopicRequest)
	case *gofkav1.Request_DeleteTopicRequest:
		return s.handleDeleteTopicRequest(r.DeleteTopicRequest)
	case *gofkav1.Request_OffsetCommitRequest:
		return s.handleOffsetCommitRequest(r.OffsetCommitRequest)
	case *gofkav1.Request_OffsetFetchRequest:
		return s.handleOffsetFetchRequest(r.OffsetFetchRequest)
	case *gofkav1.Request_JoinGroupRequest:
		return s.handleJoinGroupRequest(r.JoinGroupRequest)
	case *gofkav1.Request_HeartbeatRequest:
		return s.handleHeartbeatRequest(r.HeartbeatRequest)
	case *gofkav1.Request_SyncGroupRequest:
		return s.handleSyncGroupRequest(r.SyncGroupRequest)
	case *gofkav1.Request_LeaveGroupRequest:
		return s.handleLeaveGroupRequest(r.LeaveGroupRequest)
	case *gofkav1.Request_InitProducerIdRequest:
		return s.handleInitProducerIdRequest(r.InitProducerIdRequest)
	case *gofkav1.Request_AddPartitionsToTxnRequest:
		return s.handleAddPartitionsToTxnRequest(r.AddPartitionsToTxnRequest)
	case *gofkav1.Request_EndTxnRequest:
		return s.handleEndTxnRequest(r.EndTxnRequest)
	case *gofkav1.Request_TxnOffsetCommitRequest:
		return s.handleTxnOffsetCommitRequest(r.TxnOffsetCommitRequest)
	default:
		return nil, fmt.Errorf("unknown request type: %T", r)
	}
}

func (s *Server) handleCreateTopicRequest(req *gofkav1.CreateTopicRequest) (*gofkav1.Response, error) {
	// A request carrying per-topic config (or an explicit replication factor
	// alongside it) goes through the config-aware path; the plain path is
	// unchanged for old clients.
	var err error
	if len(req.Config) > 0 {
		err = s.broker.CreateTopicWithConfig(req.TopicName, req.NumPartitions, req.ReplicationFactor, req.Config)
	} else {
		err = s.broker.CreateTopic(req.TopicName, req.NumPartitions)
	}
	if err != nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_CreateTopicResponse{
				CreateTopicResponse: &gofkav1.CreateTopicResponse{
					Success: false,
					Message: err.Error(),
				},
			},
		}, nil
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_CreateTopicResponse{
			CreateTopicResponse: &gofkav1.CreateTopicResponse{
				Success: true,
				Message: fmt.Sprintf("Topic %s created successfully", req.TopicName),
			},
		},
	}, nil
}

func (s *Server) handleDeleteTopicRequest(req *gofkav1.DeleteTopicRequest) (*gofkav1.Response, error) {
	if err := s.broker.DeleteTopic(req.TopicName); err != nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_DeleteTopicResponse{
				DeleteTopicResponse: &gofkav1.DeleteTopicResponse{
					Success: false,
					Error:   err.Error(),
				},
			},
		}, nil
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_DeleteTopicResponse{
			DeleteTopicResponse: &gofkav1.DeleteTopicResponse{
				Success: true,
			},
		},
	}, nil
}

func (s *Server) handleMetadataRequest(req *gofkav1.MetadataRequest) (*gofkav1.Response, error) {
	// Get brokers from the broker interface
	brokerMeta := s.broker.GetBrokers()
	brokers := make([]*gofkav1.BrokerMetadata, len(brokerMeta))
	for i, broker := range brokerMeta {
		brokers[i] = &gofkav1.BrokerMetadata{
			Id:   broker.ID,
			Addr: broker.Addr,
			Rack: broker.Rack,
		}
	}

	// Get topics and their partitions
	topics := []*gofkav1.TopicMetadata{}
	for _, topicName := range s.broker.GetTopics() {
		partitionMeta := s.broker.GetPartitions(topicName)
		partitions := make([]*gofkav1.PartitionMetadata, len(partitionMeta))

		var numPartitions, replicationFactor int32 = 1, 1
		if len(partitionMeta) > 0 {
			numPartitions = partitionMeta[0].NumPartitions
			replicationFactor = partitionMeta[0].ReplicationFactor
		}

		for i, partition := range partitionMeta {
			partitions[i] = &gofkav1.PartitionMetadata{
				Id:          partition.ID,
				Leader:      partition.Leader,
				Replicas:    partition.Replicas,
				Isr:         partition.ISR,
				LeaderEpoch: partition.LeaderEpoch,
			}
		}

		topics = append(topics, &gofkav1.TopicMetadata{
			Name:              topicName,
			NumPartitions:     numPartitions,
			ReplicationFactor: replicationFactor,
			Partitions:        partitions,
		})
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_MetadataResponse{
			MetadataResponse: &gofkav1.MetadataResponse{
				Brokers: brokers,
				Topics:  topics,
			},
		},
	}, nil
}

// handleFindCoordinatorRequest resolves the coordinator broker for a consumer
// group. Like Metadata, it requires no ACL: it exposes only cluster topology.
func (s *Server) handleFindCoordinatorRequest(req *gofkav1.FindCoordinatorRequest) (*gofkav1.Response, error) {
	resp := &gofkav1.FindCoordinatorResponse{}
	id, addr, err := s.broker.FindCoordinator(req.GroupId)
	if err != nil {
		resp.Error = err.Error()
	} else {
		resp.CoordinatorId = id
		resp.CoordinatorAddr = addr
	}
	return &gofkav1.Response{
		Value: &gofkav1.Response_FindCoordinatorResponse{FindCoordinatorResponse: resp},
	}, nil
}

// handleInitProducerIdRequest starts or resumes a producer session
// (transactional when transactional_id is non-empty).
func (s *Server) handleInitProducerIdRequest(req *gofkav1.InitProducerIdRequest) (*gofkav1.Response, error) {
	resp := &gofkav1.InitProducerIdResponse{}
	pid, epoch, err := s.broker.InitProducerID(req.TransactionalId, req.TransactionTimeoutMs)
	if err != nil {
		resp.Error = err.Error()
	} else {
		resp.ProducerId = pid
		resp.ProducerEpoch = epoch
	}
	return &gofkav1.Response{
		Value: &gofkav1.Response_InitProducerIdResponse{InitProducerIdResponse: resp},
	}, nil
}

// handleAddPartitionsToTxnRequest registers partitions in a transaction.
func (s *Server) handleAddPartitionsToTxnRequest(req *gofkav1.AddPartitionsToTxnRequest) (*gofkav1.Response, error) {
	resp := &gofkav1.AddPartitionsToTxnResponse{Success: true}
	if err := s.broker.AddPartitionsToTxn(req.TransactionalId, req.ProducerId, req.ProducerEpoch, req.Topic, req.Partitions); err != nil {
		resp.Success = false
		resp.Error = err.Error()
	}
	return &gofkav1.Response{
		Value: &gofkav1.Response_AddPartitionsToTxnResponse{AddPartitionsToTxnResponse: resp},
	}, nil
}

// handleEndTxnRequest commits or aborts a transaction.
func (s *Server) handleEndTxnRequest(req *gofkav1.EndTxnRequest) (*gofkav1.Response, error) {
	resp := &gofkav1.EndTxnResponse{Success: true}
	if err := s.broker.EndTxn(req.TransactionalId, req.ProducerId, req.ProducerEpoch, req.Committed); err != nil {
		resp.Success = false
		resp.Error = err.Error()
	}
	return &gofkav1.Response{
		Value: &gofkav1.Response_EndTxnResponse{EndTxnResponse: resp},
	}, nil
}

// handleTxnOffsetCommitRequest stages a consumer-offset commit inside a
// transaction.
func (s *Server) handleTxnOffsetCommitRequest(req *gofkav1.TxnOffsetCommitRequest) (*gofkav1.Response, error) {
	resp := &gofkav1.TxnOffsetCommitResponse{Success: true}
	if err := s.broker.TxnOffsetCommit(req.TransactionalId, req.ProducerId, req.ProducerEpoch, req.GroupId, req.Topic, req.Partition, req.Offset); err != nil {
		resp.Success = false
		resp.Error = err.Error()
	}
	return &gofkav1.Response{
		Value: &gofkav1.Response_TxnOffsetCommitResponse{TxnOffsetCommitResponse: resp},
	}, nil
}

func (s *Server) handleProduceRequest(req *gofkav1.ProduceRequest) (*gofkav1.Response, error) {
	produceErr := func(err error) (*gofkav1.Response, error) {
		return &gofkav1.Response{
			Value: &gofkav1.Response_ProduceResponse{
				ProduceResponse: &gofkav1.ProduceResponse{
					Partition: req.Partition,
					Error:     err.Error(),
				},
			},
		}, nil
	}

	// A non-empty transactional_id marks this produce as part of a
	// transaction: the record is routed through the transactional produce
	// path (epoch fencing + open-transaction tracking, with the
	// transactional id doubling as the idempotence producer id).
	produceOne := func(key, value []byte, seq int64) (int64, error) {
		if req.TransactionalId != "" {
			return s.broker.ProduceTxnRecord(
				req.Topic, req.Partition, key, value,
				req.CompressionCodec, req.Acks, req.TimeoutMs,
				req.TransactionalId, req.ProducerEpoch, seq,
			)
		}
		return s.broker.ProduceRecordCompressed(
			req.Topic, req.Partition, key, value,
			req.CompressionCodec, req.Acks, req.TimeoutMs,
			req.ProducerId, seq,
		)
	}

	var lastOffset int64
	seq := req.BaseSequence
	// CompressionCodec applies to every message VALUE in the request: the
	// producer compressed them; the broker stores them compressed with the
	// codec recorded in the record envelope's attrs byte.
	// Keyed records (Records) take precedence over legacy raw Messages.
	for _, rec := range req.Records {
		offset, err := produceOne(rec.Key, rec.Value, seq)
		if err != nil {
			return produceErr(err)
		}
		lastOffset = offset
		seq++
	}
	for _, msg := range req.Messages {
		offset, err := produceOne(nil, msg, seq)
		if err != nil {
			return produceErr(err)
		}
		// Match the logging/metrics ProduceFull used to do for this path.
		logger.LogProducedMessage(req.Topic, req.Partition, offset, len(msg))
		metrics.RecordProducedMessage(req.Topic, req.Partition, len(msg))
		lastOffset = offset
		seq++
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_ProduceResponse{
			ProduceResponse: &gofkav1.ProduceResponse{
				Partition: req.Partition,
				Offset:    lastOffset,
			},
		},
	}, nil
}

func (s *Server) handleConsumeRequest(req *gofkav1.ConsumeRequest) (*gofkav1.Response, error) {
	// isolation_level 1 = read_committed: serve only records of committed
	// transactions (capped at the last stable offset). 0 = read_uncommitted.
	readCommitted := req.IsolationLevel == 1
	consumeOnce := func() (*gofkav1.Response, error) {
		msgs, hw, lso, next, err := s.broker.ConsumeBatchIsolationNext(req.Topic, req.Partition, req.Offset, req.MaxBytes, readCommitted)
		if err != nil {
			errStr := err.Error()
			// Offsets that don't exist yet are an empty response, not an error.
			if strings.Contains(errStr, "out of range") || strings.Contains(errStr, "not found in any segment") {
				return &gofkav1.Response{
					Value: &gofkav1.Response_ConsumeResponse{
						ConsumeResponse: &gofkav1.ConsumeResponse{
							Messages:         [][]byte{},
							HighWatermark:    hw,
							LastStableOffset: lso,
							NextOffset:       req.Offset,
						},
					},
				}, nil
			}
			return nil, fmt.Errorf("failed to consume message: %w", err)
		}

		return &gofkav1.Response{
			Value: &gofkav1.Response_ConsumeResponse{
				ConsumeResponse: &gofkav1.ConsumeResponse{
					Messages:         msgs,
					HighWatermark:    hw,
					LastStableOffset: lso,
					NextOffset:       next,
				},
			},
		}, nil
	}

	resp, err := consumeOnce()
	if err != nil || req.MaxWaitMs <= 0 ||
		len(resp.GetConsumeResponse().GetMessages()) > 0 {
		return resp, err
	}

	// Long-poll: no data yet, so re-check the partition every 15ms until data
	// arrives, the wait elapses, or the server shuts down. Return whatever
	// the last call produced.
	const maxWaitCapMs = 30000
	const pollInterval = 15 * time.Millisecond
	waitMs := req.MaxWaitMs
	if waitMs > maxWaitCapMs {
		waitMs = maxWaitCapMs
	}
	deadline := time.Now().Add(time.Duration(waitMs) * time.Millisecond)
	for time.Now().Before(deadline) {
		select {
		case <-s.ctx.Done():
			return resp, nil // shutting down: return the empty response
		case <-time.After(pollInterval):
		}
		resp, err = consumeOnce()
		if err != nil || len(resp.GetConsumeResponse().GetMessages()) > 0 {
			return resp, err
		}
	}
	return resp, nil
}

func (s *Server) handleOffsetCommitRequest(req *gofkav1.OffsetCommitRequest) (*gofkav1.Response, error) {
	om := s.broker.GetOffsetManagerForNetwork()
	if om == nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_OffsetCommitResponse{
				OffsetCommitResponse: &gofkav1.OffsetCommitResponse{
					Success: false,
					Error:   "offset manager not available",
				},
			},
		}, nil
	}

	err := om.CommitOffset(req.GroupId, req.Topic, req.Partition, req.Offset, req.Metadata)
	if err != nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_OffsetCommitResponse{
				OffsetCommitResponse: &gofkav1.OffsetCommitResponse{
					Success: false,
					Error:   err.Error(),
				},
			},
		}, nil
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_OffsetCommitResponse{
			OffsetCommitResponse: &gofkav1.OffsetCommitResponse{
				Success: true,
			},
		},
	}, nil
}

func (s *Server) handleOffsetFetchRequest(req *gofkav1.OffsetFetchRequest) (*gofkav1.Response, error) {
	om := s.broker.GetOffsetManagerForNetwork()
	if om == nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_OffsetFetchResponse{
				OffsetFetchResponse: &gofkav1.OffsetFetchResponse{
					Offset: -1,
					Error:  "offset manager not available",
				},
			},
		}, nil
	}

	offset, err := om.FetchOffset(req.GroupId, req.Topic, req.Partition)
	if err != nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_OffsetFetchResponse{
				OffsetFetchResponse: &gofkav1.OffsetFetchResponse{
					Offset: -1,
					Error:  err.Error(),
				},
			},
		}, nil
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_OffsetFetchResponse{
			OffsetFetchResponse: &gofkav1.OffsetFetchResponse{
				Offset: offset,
			},
		},
	}, nil
}

func (s *Server) handleJoinGroupRequest(req *gofkav1.JoinGroupRequest) (*gofkav1.Response, error) {
	cgc := s.broker.GetConsumerGroupCoordinatorForNetwork()
	if cgc == nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_JoinGroupResponse{
				JoinGroupResponse: &gofkav1.JoinGroupResponse{
					Error: "consumer group coordinator not available",
				},
			},
		}, nil
	}

	group, err := cgc.JoinGroup(req.GroupId, req.MemberId, req.ClientId, req.ClientHost, req.SessionTimeout, req.Subscriptions)
	if err != nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_JoinGroupResponse{
				JoinGroupResponse: &gofkav1.JoinGroupResponse{
					Error: err.Error(),
				},
			},
		}, nil
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_JoinGroupResponse{
			JoinGroupResponse: &gofkav1.JoinGroupResponse{
				GroupId:    group.GetGroupID(),
				Generation: group.GetGeneration(),
				MemberId:   req.MemberId,
				LeaderId:   group.GetLeaderID(),
			},
		},
	}, nil
}

func (s *Server) handleHeartbeatRequest(req *gofkav1.HeartbeatRequest) (*gofkav1.Response, error) {
	cgc := s.broker.GetConsumerGroupCoordinatorForNetwork()
	if cgc == nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_HeartbeatResponse{
				HeartbeatResponse: &gofkav1.HeartbeatResponse{
					Success: false,
					Error:   "consumer group coordinator not available",
				},
			},
		}, nil
	}

	err := cgc.Heartbeat(req.GroupId, req.MemberId, req.Generation)
	if err != nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_HeartbeatResponse{
				HeartbeatResponse: &gofkav1.HeartbeatResponse{
					Success: false,
					Error:   err.Error(),
				},
			},
		}, nil
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_HeartbeatResponse{
			HeartbeatResponse: &gofkav1.HeartbeatResponse{
				Success: true,
			},
		},
	}, nil
}

func (s *Server) handleSyncGroupRequest(req *gofkav1.SyncGroupRequest) (*gofkav1.Response, error) {
	cgc := s.broker.GetConsumerGroupCoordinatorForNetwork()
	if cgc == nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_SyncGroupResponse{
				SyncGroupResponse: &gofkav1.SyncGroupResponse{
					Error: "consumer group coordinator not available",
				},
			},
		}, nil
	}

	group, err := cgc.SyncGroup(req.GroupId, req.MemberId, req.Generation)
	if err != nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_SyncGroupResponse{
				SyncGroupResponse: &gofkav1.SyncGroupResponse{
					Error: err.Error(),
				},
			},
		}, nil
	}

	// Get this member's assigned partitions
	assignments := group.GetAssignments()
	assignedPartitions := assignments[req.MemberId]

	return &gofkav1.Response{
		Value: &gofkav1.Response_SyncGroupResponse{
			SyncGroupResponse: &gofkav1.SyncGroupResponse{
				AssignedPartitions: assignedPartitions,
				Generation:         group.GetGeneration(),
			},
		},
	}, nil
}

func (s *Server) handleLeaveGroupRequest(req *gofkav1.LeaveGroupRequest) (*gofkav1.Response, error) {
	cgc := s.broker.GetConsumerGroupCoordinatorForNetwork()
	if cgc == nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_LeaveGroupResponse{
				LeaveGroupResponse: &gofkav1.LeaveGroupResponse{
					Success: false,
					Error:   "consumer group coordinator not available",
				},
			},
		}, nil
	}

	err := cgc.LeaveGroup(req.GroupId, req.MemberId)
	if err != nil {
		return &gofkav1.Response{
			Value: &gofkav1.Response_LeaveGroupResponse{
				LeaveGroupResponse: &gofkav1.LeaveGroupResponse{
					Success: false,
					Error:   err.Error(),
				},
			},
		}, nil
	}

	return &gofkav1.Response{
		Value: &gofkav1.Response_LeaveGroupResponse{
			LeaveGroupResponse: &gofkav1.LeaveGroupResponse{
				Success: true,
			},
		},
	}, nil
}
