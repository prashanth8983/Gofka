package broker

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"time"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// BrokerClient handles communication with other brokers
type BrokerClient struct {
	mu          sync.RWMutex
	connections map[string]*grpc.ClientConn
	clients     map[string]gofkav1.GofkaServiceClient
	timeout     time.Duration

	// tlsConfig, when non-nil, secures every outbound inter-broker
	// connection (and presents this broker's certificate for mTLS when the
	// config carries one). nil dials insecurely.
	tlsConfig *tls.Config
}

// NewBrokerClient creates a new broker client. A nil tlsConfig dials other
// brokers without transport security; a non-nil config enables TLS for all
// inter-broker connections.
func NewBrokerClient(tlsConfig *tls.Config) *BrokerClient {
	return &BrokerClient{
		connections: make(map[string]*grpc.ClientConn),
		clients:     make(map[string]gofkav1.GofkaServiceClient),
		timeout:     30 * time.Second,
		tlsConfig:   tlsConfig,
	}
}

// Connect establishes a connection to a broker
func (bc *BrokerClient) Connect(brokerAddr string) error {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	// Check if already connected
	if _, exists := bc.connections[brokerAddr]; exists {
		return nil
	}

	// Parse address and add default port if needed
	host, port, err := net.SplitHostPort(brokerAddr)
	if err != nil {
		// No port specified, add default
		brokerAddr = net.JoinHostPort(brokerAddr, "9092")
		host = brokerAddr
	} else {
		brokerAddr = net.JoinHostPort(host, port)
	}

	// Create gRPC connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	creds := insecure.NewCredentials()
	if bc.tlsConfig != nil {
		creds = credentials.NewTLS(bc.tlsConfig)
	}
	conn, err := grpc.DialContext(ctx, brokerAddr,
		grpc.WithTransportCredentials(creds),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("failed to connect to broker %s: %w", brokerAddr, err)
	}

	bc.connections[brokerAddr] = conn
	bc.clients[brokerAddr] = gofkav1.NewGofkaServiceClient(conn)

	return nil
}

// Disconnect closes a connection to a broker
func (bc *BrokerClient) Disconnect(brokerAddr string) error {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	conn, exists := bc.connections[brokerAddr]
	if !exists {
		return nil
	}

	err := conn.Close()
	delete(bc.connections, brokerAddr)
	delete(bc.clients, brokerAddr)

	return err
}

// Close closes all connections
func (bc *BrokerClient) Close() error {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	var lastErr error
	for addr, conn := range bc.connections {
		if err := conn.Close(); err != nil {
			lastErr = err
		}
		delete(bc.connections, addr)
		delete(bc.clients, addr)
	}

	return lastErr
}

// client returns (connecting if needed) the gRPC client for a broker.
func (bc *BrokerClient) client(brokerAddr string) (gofkav1.GofkaServiceClient, error) {
	bc.mu.RLock()
	client, exists := bc.clients[brokerAddr]
	bc.mu.RUnlock()

	if exists {
		return client, nil
	}
	if err := bc.Connect(brokerAddr); err != nil {
		return nil, err
	}
	bc.mu.RLock()
	client = bc.clients[brokerAddr]
	bc.mu.RUnlock()
	if client == nil {
		return nil, fmt.Errorf("no client for %s", brokerAddr)
	}
	return client, nil
}

// FetchFromLeader fetches records from a leader broker (no long poll: a
// caught-up fetch returns immediately empty).
func (bc *BrokerClient) FetchFromLeader(brokerAddr, topic string, partition int32, fetchOffset, maxBytes int64, replicaID string, leaderEpoch int32) (*gofkav1.ReplicaFetchResponse, error) {
	return bc.FetchFromLeaderLongPoll(context.Background(), brokerAddr, topic, partition, fetchOffset, maxBytes, replicaID, leaderEpoch, 0)
}

// FetchFromLeaderLongPoll fetches records from a leader broker, asking it to
// hold the fetch open up to maxWaitMs when the follower is caught up (0
// preserves the immediate-return behavior). The RPC deadline is sized to the
// wait — maxWaitMs plus a 5s network/processing allowance — so a held fetch
// can never be killed by its own transport timeout. ctx bounds the call's
// lifetime in addition to the deadline (pass the replica manager's context so
// shutdown cancels in-flight long polls promptly).
func (bc *BrokerClient) FetchFromLeaderLongPoll(ctx context.Context, brokerAddr, topic string, partition int32, fetchOffset, maxBytes int64, replicaID string, leaderEpoch, maxWaitMs int32) (*gofkav1.ReplicaFetchResponse, error) {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to leader: %w", err)
	}

	timeout := bc.timeout
	if maxWaitMs > 0 {
		timeout = time.Duration(maxWaitMs)*time.Millisecond + 5*time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req := &gofkav1.ReplicaFetchRequest{
		Topic:       topic,
		Partition:   partition,
		FetchOffset: fetchOffset,
		MaxBytes:    maxBytes,
		ReplicaId:   replicaID,
		LeaderEpoch: leaderEpoch,
		MaxWaitMs:   maxWaitMs,
	}

	resp, err := client.ReplicaFetch(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("replica fetch failed: %w", err)
	}

	return resp, nil
}

// SendBrokerHeartbeat reports liveness and led-partition status to the
// controller.
func (bc *BrokerClient) SendBrokerHeartbeat(brokerAddr string, req *gofkav1.BrokerHeartbeatRequest) (*gofkav1.BrokerHeartbeatResponse, error) {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to controller: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.BrokerHeartbeat(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("broker heartbeat failed: %w", err)
	}
	return resp, nil
}

// CreateTopicOnBroker forwards a topic-creation request to another broker
// (used to route creation to the controller).
func (bc *BrokerClient) CreateTopicOnBroker(brokerAddr, topicName string, numPartitions, replicationFactor int32) error {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to controller: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.CreateTopic(ctx, &gofkav1.CreateTopicRequest{
		TopicName:         topicName,
		NumPartitions:     numPartitions,
		ReplicationFactor: replicationFactor,
	})
	if err != nil {
		return fmt.Errorf("create topic RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("create topic failed: %s", resp.Message)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Coordinator proxying: group-scoped requests received by a non-coordinator
// broker are forwarded to the group's coordinator with these helpers. The
// receiving side (grpcBrokerWrapper) always executes locally and returns a
// "not coordinator" error instead of re-proxying, so forwarding cannot loop.
// ---------------------------------------------------------------------------

// CommitOffsetOnBroker forwards an offset commit to the group's coordinator.
func (bc *BrokerClient) CommitOffsetOnBroker(brokerAddr, groupID, topic string, partition int32, offset int64, metadata string) error {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.OffsetCommit(ctx, &gofkav1.OffsetCommitRequest{
		GroupId:   groupID,
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Metadata:  metadata,
	})
	if err != nil {
		return fmt.Errorf("offset commit RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("offset commit failed on coordinator: %s", resp.Error)
	}
	return nil
}

// FetchOffsetFromBroker fetches a committed offset from the group's coordinator.
func (bc *BrokerClient) FetchOffsetFromBroker(brokerAddr, groupID, topic string, partition int32) (int64, error) {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return -1, fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.OffsetFetch(ctx, &gofkav1.OffsetFetchRequest{
		GroupId:   groupID,
		Topic:     topic,
		Partition: partition,
	})
	if err != nil {
		return -1, fmt.Errorf("offset fetch RPC failed: %w", err)
	}
	if resp.Error != "" {
		return -1, fmt.Errorf("offset fetch failed on coordinator: %s", resp.Error)
	}
	return resp.Offset, nil
}

// JoinGroupOnBroker forwards a group join to the group's coordinator.
func (bc *BrokerClient) JoinGroupOnBroker(brokerAddr string, req *gofkav1.JoinGroupRequest) (*gofkav1.JoinGroupResponse, error) {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.JoinGroup(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("join group RPC failed: %w", err)
	}
	if resp.Error != "" {
		return nil, fmt.Errorf("join group failed on coordinator: %s", resp.Error)
	}
	return resp, nil
}

// SyncGroupOnBroker forwards a group sync to the group's coordinator.
func (bc *BrokerClient) SyncGroupOnBroker(brokerAddr, groupID, memberID string, generation int32) (*gofkav1.SyncGroupResponse, error) {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.SyncGroup(ctx, &gofkav1.SyncGroupRequest{
		GroupId:    groupID,
		MemberId:   memberID,
		Generation: generation,
	})
	if err != nil {
		return nil, fmt.Errorf("sync group RPC failed: %w", err)
	}
	if resp.Error != "" {
		return nil, fmt.Errorf("sync group failed on coordinator: %s", resp.Error)
	}
	return resp, nil
}

// HeartbeatOnBroker forwards a consumer heartbeat to the group's coordinator.
func (bc *BrokerClient) HeartbeatOnBroker(brokerAddr, groupID, memberID string, generation int32) error {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.Heartbeat(ctx, &gofkav1.HeartbeatRequest{
		GroupId:    groupID,
		MemberId:   memberID,
		Generation: generation,
	})
	if err != nil {
		return fmt.Errorf("heartbeat RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("heartbeat failed on coordinator: %s", resp.Error)
	}
	return nil
}

// LeaveGroupOnBroker forwards a group leave to the group's coordinator.
func (bc *BrokerClient) LeaveGroupOnBroker(brokerAddr, groupID, memberID string) error {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.LeaveGroup(ctx, &gofkav1.LeaveGroupRequest{
		GroupId:  groupID,
		MemberId: memberID,
	})
	if err != nil {
		return fmt.Errorf("leave group RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("leave group failed on coordinator: %s", resp.Error)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Transaction proxying: txn-scoped requests received by a broker that does
// not coordinate the transactional id are forwarded to its coordinator, and
// the coordinator pushes commit/abort markers to partition leaders with
// WriteTxnMarkerOnBroker. As with group proxying, the receiving side never
// re-proxies, so forwarding cannot loop.
// ---------------------------------------------------------------------------

// InitProducerIdOnBroker forwards InitProducerId to the txn coordinator.
func (bc *BrokerClient) InitProducerIdOnBroker(brokerAddr, transactionalID string, timeoutMs int32) (string, int32, error) {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return "", 0, fmt.Errorf("failed to connect to txn coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.InitProducerId(ctx, &gofkav1.InitProducerIdRequest{
		TransactionalId:      transactionalID,
		TransactionTimeoutMs: timeoutMs,
	})
	if err != nil {
		return "", 0, fmt.Errorf("init producer id RPC failed: %w", err)
	}
	if resp.Error != "" {
		return "", 0, fmt.Errorf("init producer id failed on coordinator: %s", resp.Error)
	}
	return resp.ProducerId, resp.ProducerEpoch, nil
}

// AddPartitionsToTxnOnBroker forwards AddPartitionsToTxn to the coordinator.
func (bc *BrokerClient) AddPartitionsToTxnOnBroker(brokerAddr, transactionalID, producerID string, producerEpoch int32, topic string, partitions []int32) error {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to txn coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.AddPartitionsToTxn(ctx, &gofkav1.AddPartitionsToTxnRequest{
		TransactionalId: transactionalID,
		ProducerId:      producerID,
		ProducerEpoch:   producerEpoch,
		Topic:           topic,
		Partitions:      partitions,
	})
	if err != nil {
		return fmt.Errorf("add partitions to txn RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("add partitions to txn failed on coordinator: %s", resp.Error)
	}
	return nil
}

// TxnOffsetCommitOnBroker forwards a staged offset commit to the coordinator.
func (bc *BrokerClient) TxnOffsetCommitOnBroker(brokerAddr, transactionalID, producerID string, producerEpoch int32, groupID, topic string, partition int32, offset int64) error {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to txn coordinator: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.TxnOffsetCommit(ctx, &gofkav1.TxnOffsetCommitRequest{
		TransactionalId: transactionalID,
		ProducerId:      producerID,
		ProducerEpoch:   producerEpoch,
		GroupId:         groupID,
		Topic:           topic,
		Partition:       partition,
		Offset:          offset,
	})
	if err != nil {
		return fmt.Errorf("txn offset commit RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("txn offset commit failed on coordinator: %s", resp.Error)
	}
	return nil
}

// EndTxnOnBroker forwards EndTxn to the coordinator.
func (bc *BrokerClient) EndTxnOnBroker(brokerAddr, transactionalID, producerID string, producerEpoch int32, committed bool) error {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to txn coordinator: %w", err)
	}

	// EndTxn fans out marker writes; give it a generous deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := client.EndTxn(ctx, &gofkav1.EndTxnRequest{
		TransactionalId: transactionalID,
		ProducerId:      producerID,
		ProducerEpoch:   producerEpoch,
		Committed:       committed,
	})
	if err != nil {
		return fmt.Errorf("end txn RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("end txn failed on coordinator: %s", resp.Error)
	}
	return nil
}

// WriteTxnMarkerOnBroker asks a partition leader to append a commit/abort
// control record (sent by the transaction coordinator during EndTxn).
func (bc *BrokerClient) WriteTxnMarkerOnBroker(brokerAddr, topic string, partition int32, producerID string, producerEpoch int32, committed bool) error {
	client, err := bc.client(brokerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to partition leader: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	resp, err := client.WriteTxnMarker(ctx, &gofkav1.WriteTxnMarkerRequest{
		Topic:         topic,
		Partition:     partition,
		ProducerId:    producerID,
		ProducerEpoch: producerEpoch,
		Committed:     committed,
	})
	if err != nil {
		return fmt.Errorf("write txn marker RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("write txn marker failed on leader: %s", resp.Error)
	}
	return nil
}

// SendHeartbeatToLeader sends a heartbeat to the leader
func (bc *BrokerClient) SendHeartbeatToLeader(brokerAddr, replicaID, topic string, partition int32, currentOffset int64) (*gofkav1.ReplicaHeartbeatResponse, error) {
	bc.mu.RLock()
	client, exists := bc.clients[brokerAddr]
	bc.mu.RUnlock()

	if !exists {
		// Try to connect
		if err := bc.Connect(brokerAddr); err != nil {
			return nil, fmt.Errorf("failed to connect to leader: %w", err)
		}
		bc.mu.RLock()
		client = bc.clients[brokerAddr]
		bc.mu.RUnlock()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req := &gofkav1.ReplicaHeartbeatRequest{
		ReplicaId:     replicaID,
		Topic:         topic,
		Partition:     partition,
		CurrentOffset: currentOffset,
	}

	resp, err := client.ReplicaHeartbeat(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("replica heartbeat failed: %w", err)
	}

	return resp, nil
}

// GetMetadata fetches metadata from a broker
func (bc *BrokerClient) GetMetadata(brokerAddr string, topics []string) (*gofkav1.MetadataResponse, error) {
	bc.mu.RLock()
	client, exists := bc.clients[brokerAddr]
	bc.mu.RUnlock()

	if !exists {
		// Try to connect
		if err := bc.Connect(brokerAddr); err != nil {
			return nil, fmt.Errorf("failed to connect to broker: %w", err)
		}
		bc.mu.RLock()
		client = bc.clients[brokerAddr]
		bc.mu.RUnlock()
	}

	ctx, cancel := context.WithTimeout(context.Background(), bc.timeout)
	defer cancel()

	req := &gofkav1.MetadataRequest{
		Topics: topics,
	}

	resp, err := client.GetMetadata(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("metadata fetch failed: %w", err)
	}

	return resp, nil
}
