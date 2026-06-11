package broker

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/compression"
	"github.com/prashanth8983/gofka/pkg/crc"
	"github.com/prashanth8983/gofka/pkg/health"
	"github.com/prashanth8983/gofka/pkg/kafkabridge"
	"github.com/prashanth8983/gofka/pkg/kraft"
	"github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/metadata"
	"github.com/prashanth8983/gofka/pkg/metrics"
	"github.com/prashanth8983/gofka/pkg/network"
	"github.com/prashanth8983/gofka/pkg/network/protocol"
	"github.com/prashanth8983/gofka/pkg/security"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/proto"
)

// Broker handles message processing and storage.
type Broker struct {
	mu      sync.RWMutex
	ctx     context.Context
	cancel  context.CancelFunc
	running bool

	// Components
	logs map[string]*log.Log
	// logsSnapshot is a lock-free read-mostly copy of b.logs used by the hot
	// produce/consume paths so they never touch b.mu. It is rebuilt after
	// every mutation made through broker.go and refreshed periodically (see
	// logsSnapshotRefreshLoop) to absorb deletions performed elsewhere
	// (cleanupDeletedTopics). A stale hit on a just-closed log is self-healed
	// by the closed-log retry in produceRecordInternal.
	logsSnapshot atomic.Pointer[map[string]*log.Log]
	server       *network.Server
	grpcServer    *grpc.Server
	consensus     *kraft.Consensus
	metadataStore *metadata.MetadataStore

	// New core infrastructure components
	replicationManager       *ReplicaManager
	consumerGroupCoordinator *ConsumerGroupCoordinator
	offsetManager            *OffsetManager
	crcValidator             *crc.MessageCRC
	healthService            *health.Service
	metricsServer            *http.Server
	producerState            *producerStateManager
	controller               *controllerState
	txnCoordinator           *txnCoordinator
	txnPartitions            *txnPartitionTracker
	serverTLS                *tls.Config
	kafkaServer              *kafkabridge.Server
	kafkaAddr                string
	remoteStorage            log.RemoteStorage
	// clientTLS secures outbound inter-broker connections when TLS is
	// enabled (nil otherwise). It must be set before NewReplicaManager(b)
	// is called, because the ReplicaManager's BrokerClient captures it.
	clientTLS     *tls.Config
	authenticator *security.Authenticator

	// producedMetrics caches pre-resolved Prometheus series per
	// topic-partition so the produce hot path does not pay the label
	// hashing/locking of WithLabelValues on every message.
	producedMetrics sync.Map // logKey -> *producedSeries

	// Configuration
	addr                     string
	logDir                   string
	raftAddr                 string
	raftDir                  string
	nodeID                   string
	rack                     string
	minInsyncReplicas        int32
	defaultAcks              int32
	defaultTimeoutMs         int32
	defaultReplicationFactor int32
	maxMessageBytes          int
}

// Config holds broker construction options beyond the basic addresses.
type Config struct {
	NodeID   string
	Addr     string
	LogDir   string
	RaftAddr string
	RaftDir  string

	// Rack identifies the broker's failure domain (datacenter rack,
	// availability zone). When set on more than one distinct value across the
	// cluster, topic placement spreads each partition's replicas across racks
	// and rack-aware consumers may fetch from a same-rack follower. Empty
	// means "no rack" (the pre-rack behavior).
	Rack string

	// MinInsyncReplicas is the minimum ISR size required for acks=all
	// produces to succeed.
	MinInsyncReplicas int32
	// DefaultReplicationFactor is used for auto-created topics.
	DefaultReplicationFactor int32
	// MaxMessageBytes caps individual message size (default 1MB).
	MaxMessageBytes int

	// TLS configures encryption of the client listener and gRPC server.
	TLS security.TLSOptions
	// UsersFile enables SASL (PLAIN/SCRAM-SHA-256) authentication + ACLs
	// when non-empty.
	UsersFile string

	// ProduceByteRate / FetchByteRate cap per-principal throughput
	// (bytes/sec, 0 = unlimited).
	ProduceByteRate int64
	FetchByteRate   int64

	// KafkaAddr, when non-empty, starts a Kafka wire-protocol listener so
	// real Kafka clients can produce/consume against this broker.
	KafkaAddr string

	// RemoteStorageDir, when non-empty, enables the tiered-storage remote
	// tier (filesystem-backed) for topics with remote.storage.enable=true.
	RemoteStorageDir string
}

// NewBroker creates a new Broker instance with default configuration.
func NewBroker(nodeID, addr, logDir, raftAddr, raftDir string) (*Broker, error) {
	return NewBrokerWithConfig(&Config{
		NodeID:   nodeID,
		Addr:     addr,
		LogDir:   logDir,
		RaftAddr: raftAddr,
		RaftDir:  raftDir,
	})
}

// NewBrokerWithConfig creates a new Broker instance.
func NewBrokerWithConfig(cfg *Config) (*Broker, error) {
	nodeID, addr := cfg.NodeID, cfg.Addr
	logDir, raftAddr, raftDir := cfg.LogDir, cfg.RaftAddr, cfg.RaftDir
	// Initialize structured logging
	logger.Init(logger.Config{
		Level:      "info",
		Encoding:   "json",
		OutputPath: "stdout",
		Component:  fmt.Sprintf("broker-%s", nodeID),
	})

	logger.Info("Starting broker", zap.String("node_id", nodeID), zap.String("addr", addr))

	// Input validation
	if nodeID == "" {
		return nil, fmt.Errorf("node ID cannot be empty")
	}
	if logDir == "" {
		return nil, fmt.Errorf("log directory cannot be empty")
	}
	if raftAddr == "" {
		return nil, fmt.Errorf("raft address cannot be empty")
	}
	if raftDir == "" {
		return nil, fmt.Errorf("raft directory cannot be empty")
	}

	ctx, cancel := context.WithCancel(context.Background())

	b := &Broker{
		ctx:                      ctx,
		cancel:                   cancel,
		logs:                     make(map[string]*log.Log),
		addr:                     addr,
		logDir:                   logDir,
		raftAddr:                 raftAddr,
		raftDir:                  raftDir,
		nodeID:                   nodeID,
		rack:                     cfg.Rack,
		minInsyncReplicas:        1,    // Default: at least 1 replica (leader) must ack
		defaultAcks:              1,    // Default: wait for leader ack only
		defaultTimeoutMs:         5000, // Default: 5 second timeout
		defaultReplicationFactor: 1,
		maxMessageBytes:          1024 * 1024, // 1MB, like Kafka's message.max.bytes
		crcValidator:             crc.NewMessageCRC(),
		healthService:            health.NewService(5 * time.Second),
		producerState:            newProducerStateManager(),
		controller:               newControllerState(),
	}
	b.txnCoordinator = newTxnCoordinator(b)
	b.txnPartitions = newTxnPartitionTracker(b)

	// Apply optional configuration.
	if cfg.MinInsyncReplicas > 0 {
		b.minInsyncReplicas = cfg.MinInsyncReplicas
	}
	if cfg.DefaultReplicationFactor > 0 {
		b.defaultReplicationFactor = cfg.DefaultReplicationFactor
	}
	if cfg.MaxMessageBytes > 0 {
		b.maxMessageBytes = cfg.MaxMessageBytes
	}
	if cfg.TLS.Enabled() {
		tlsConfig, err := cfg.TLS.ServerConfig()
		if err != nil {
			cancel()
			return nil, fmt.Errorf("failed to load TLS configuration: %w", err)
		}
		b.serverTLS = tlsConfig

		// Inter-broker (client-side) TLS: replication fetches, coordinator
		// proxying, and cluster joins all dial other brokers' gRPC ports,
		// which require TLS once the cluster runs with --tls.cert. When
		// mutual TLS is required, ClientConfig() also presents this
		// broker's own certificate.
		clientTLS, err := cfg.TLS.ClientConfig()
		if err != nil {
			cancel()
			return nil, fmt.Errorf("failed to load inter-broker TLS configuration: %w", err)
		}
		b.clientTLS = clientTLS
	}
	if cfg.UsersFile != "" {
		auth, err := security.LoadAuthenticator(cfg.UsersFile)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("failed to load users file: %w", err)
		}
		b.authenticator = auth
		logger.Info("SASL/PLAIN authentication enabled", zap.String("users_file", cfg.UsersFile))
	}
	if cfg.RemoteStorageDir != "" {
		remote, err := log.NewFilesystemRemoteStorage(cfg.RemoteStorageDir)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("failed to initialize remote storage: %w", err)
		}
		b.remoteStorage = remote
		logger.Info("Tiered storage enabled", zap.String("remote_dir", cfg.RemoteStorageDir))
	}
	b.kafkaAddr = cfg.KafkaAddr

	// Extract port from addr for network server
	// Default to 9092 if no port specified
	port := 9092
	if addr != "" {
		if strings.Contains(addr, ":") {
			parts := strings.Split(addr, ":")
			if len(parts) == 2 && parts[1] != "" {
				if p, err := strconv.Atoi(parts[1]); err == nil {
					port = p
				}
			}
		}
	}
	server := network.NewServerWithConfig(b, port, network.ServerConfig{
		TLS:             b.serverTLS,
		Auth:            b.authenticator,
		ProduceByteRate: cfg.ProduceByteRate,
		FetchByteRate:   cfg.FetchByteRate,
	})

	fsm := kraft.NewFSM()
	consensus, err := kraft.NewConsensus(nodeID, raftAddr, raftDir, fsm, false) // No cleanup needed for broker
	if err != nil {
		cancel()
		return nil, fmt.Errorf("failed to create consensus: %w", err)
	}

	b.server = server
	b.consensus = consensus
	b.metadataStore = fsm.MetadataStore()

	// Initialize new core infrastructure components
	b.replicationManager = NewReplicaManager(b)
	b.consumerGroupCoordinator = NewConsumerGroupCoordinator(b)
	b.offsetManager = NewOffsetManager(b, filepath.Join(logDir, "offsets"))

	return b, nil
}

// Start starts the broker.
func (b *Broker) Start(bootstrap bool, peers []string) error {
	b.mu.Lock()
	if b.running {
		b.mu.Unlock()
		return fmt.Errorf("broker already running")
	}
	b.running = true
	b.mu.Unlock()

	logger.Info("Starting broker", zap.String("node_id", b.nodeID), zap.Bool("bootstrap", bootstrap), zap.Strings("peers", peers))

	// If bootstrapping, cleanup existing Raft state first
	if bootstrap {
		if err := b.cleanupRaftState(); err != nil {
			logger.Warn("Failed to cleanup Raft state", zap.Error(err))
		}
	}

	// Add self to metadata store first
	b.metadataStore.AddBroker(&metadata.Broker{
		ID:   b.nodeID,
		Addr: b.addr,
		Rack: b.rack,
	})

	// Start core infrastructure components first (they don't depend on consensus)
	if err := b.replicationManager.Start(); err != nil {
		return fmt.Errorf("failed to start replication manager: %w", err)
	}

	if err := b.consumerGroupCoordinator.Start(); err != nil {
		return fmt.Errorf("failed to start consumer group coordinator: %w", err)
	}

	if err := b.offsetManager.Start(); err != nil {
		return fmt.Errorf("failed to start offset manager: %w", err)
	}

	// Start network server early so broker can accept connections
	if err := b.server.Start(); err != nil {
		return fmt.Errorf("failed to start network server: %w", err)
	}

	// Start consensus in the background - it shouldn't block broker operation
	go func() {
		logger.Debug("Starting consensus in background")
		if err := b.consensus.Start(bootstrap, peers); err != nil {
			logger.Warn("Consensus failed to start, broker will continue in standalone mode", zap.Error(err))
		} else {
			logger.Info("Consensus started successfully")
		}
	}()

	// Start gRPC server (for cluster management and replication)
	if err := b.startGRPCServer(); err != nil {
		return fmt.Errorf("failed to start gRPC server: %w", err)
	}

	// Register health checkers
	b.registerHealthCheckers()

	// Start metrics and health check server
	if err := b.startMetricsServer(); err != nil {
		logger.Warn("Failed to start metrics server", zap.Error(err))
		// Don't fail broker start if metrics server fails
	}

	// If not bootstrapping and we have peers, try to join the cluster
	if !bootstrap && len(peers) > 0 {
		go b.attemptJoinCluster(peers)
	}

	// Start controller loops: broker heartbeats, failover monitoring, and
	// producer-session expiry.
	b.startControllerLoops()

	// Keep the lock-free logs snapshot reconciled with the authoritative map
	// (deletions happen outside the snapshot-maintaining code paths).
	go b.logsSnapshotRefreshLoop()

	// Start the periodic metrics publisher.
	b.startMetricsLoop()

	// Start the Kafka wire-protocol bridge when configured.
	if b.kafkaAddr != "" {
		if err := b.startKafkaBridge(b.kafkaAddr); err != nil {
			return fmt.Errorf("failed to start kafka bridge: %w", err)
		}
	}

	logger.Info("Broker started successfully",
		zap.String("broker_id", b.nodeID),
		zap.String("addr", b.addr),
		zap.Bool("bootstrap", bootstrap))

	// Update metrics
	metrics.BrokerUp.WithLabelValues(b.nodeID).Set(1)

	return nil
}

// startGRPCServer starts the gRPC server for cluster management
func (b *Broker) startGRPCServer() error {
	// Extract port from broker address
	port := 9092
	if b.addr != "" {
		if strings.Contains(b.addr, ":") {
			parts := strings.Split(b.addr, ":")
			if len(parts) == 2 && parts[1] != "" {
				if p, err := strconv.Atoi(parts[1]); err == nil {
					port = p
				}
			}
		}
	}

	// Use port + 1000 for gRPC (e.g., 9092 -> 10092)
	grpcPort := port + 1000
	grpcAddr := fmt.Sprintf(":%d", grpcPort)

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", grpcAddr, err)
	}

	var grpcOpts []grpc.ServerOption
	if b.serverTLS != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(b.serverTLS)))
	}
	b.grpcServer = grpc.NewServer(grpcOpts...)
	gofkav1.RegisterGofkaServiceServer(b.grpcServer, &grpcBrokerWrapper{broker: b})

	go func() {
		logger.Info("gRPC server listening", zap.String("addr", grpcAddr))
		if err := b.grpcServer.Serve(lis); err != nil {
			logger.Error("gRPC server error", zap.Error(err))
		}
	}()

	return nil
}

// attemptJoinCluster tries to join an existing cluster, retrying until it
// succeeds or a deadline passes. A single pass can fail transiently (the
// bootstrap node may still be electing itself, or its gRPC server may not be
// listening yet); without retries one unlucky pass left the broker
// permanently outside the cluster.
func (b *Broker) attemptJoinCluster(peers []string) {
	logger.Info("Attempting to join cluster", zap.Strings("peers", peers))

	// Wait a bit for the network server to be fully ready
	time.Sleep(2 * time.Second)

	deadline := time.Now().Add(60 * time.Second)
	for {
		if b.tryJoinCluster(peers) {
			return
		}
		if time.Now().After(deadline) {
			logger.Warn("Could not join cluster through any peer; giving up")
			return
		}
		select {
		case <-b.ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// tryJoinCluster makes one pass over the peers, attempting a gRPC
// JoinCluster against each (following a leader redirect if offered). It
// returns true once this node has been added as a Raft voter.
func (b *Broker) tryJoinCluster(peers []string) bool {
	// Try each peer to find the leader
	for _, peerRaftAddr := range peers {
		if peerRaftAddr == "" {
			continue
		}

		// Convert Raft address to broker address (port - 10000)
		brokerAddr := convertRaftAddrToBrokerAddr(peerRaftAddr)
		if brokerAddr == "" {
			logger.Warn("Could not convert Raft address", zap.String("raft_addr", peerRaftAddr))
			continue
		}

		logger.Debug("Sending join request", zap.String("broker_addr", brokerAddr))

		// Use the broker client to send join request (carries inter-broker
		// TLS credentials when the cluster runs with TLS enabled).
		client := NewBrokerClient(b.clientTLS)
		defer client.Close()

		if err := client.Connect(brokerAddr); err != nil {
			logger.Warn("Failed to connect to broker", zap.String("addr", brokerAddr), zap.Error(err))
			continue
		}

		// Send join cluster request
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		grpcClient := client.clients[brokerAddr]
		resp, err := grpcClient.JoinCluster(ctx, &gofkav1.JoinClusterRequest{
			NodeId:        b.nodeID,
			RaftAddress:   b.raftAddr,
			BrokerAddress: b.addr,
		})

		if err != nil {
			logger.Warn("Join cluster RPC failed", zap.String("addr", brokerAddr), zap.Error(err))
			continue
		}

		if resp.Success {
			logger.Info("Successfully joined cluster", zap.String("via", brokerAddr))
			return true
		}

		// If not the leader, try the leader address
		if !resp.IsLeader && resp.LeaderAddress != "" {
			logger.Debug("Peer is not leader, redirecting", zap.String("peer", brokerAddr), zap.String("leader", resp.LeaderAddress))

			// Convert leader's Raft address to gRPC address
			leaderGrpcAddr := convertRaftAddrToBrokerAddr(resp.LeaderAddress)
			if leaderGrpcAddr == "" {
				logger.Warn("Could not convert leader Raft address", zap.String("leader_addr", resp.LeaderAddress))
				continue
			}

			logger.Debug("Retrying join request to leader", zap.String("leader_addr", leaderGrpcAddr))

			// Create new client for leader (same inter-broker credentials).
			leaderClient := NewBrokerClient(b.clientTLS)
			defer leaderClient.Close()

			if err := leaderClient.Connect(leaderGrpcAddr); err != nil {
				logger.Warn("Failed to connect to leader", zap.String("addr", leaderGrpcAddr), zap.Error(err))
				continue
			}

			leaderGrpcClient := leaderClient.clients[leaderGrpcAddr]
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			leaderResp, err := leaderGrpcClient.JoinCluster(ctx, &gofkav1.JoinClusterRequest{
				NodeId:        b.nodeID,
				RaftAddress:   b.raftAddr,
				BrokerAddress: b.addr,
			})

			if err != nil {
				logger.Warn("Failed to send join request to leader", zap.Error(err))
				continue
			}

			if leaderResp.Success {
				logger.Info("Successfully joined cluster via leader", zap.String("leader_addr", leaderGrpcAddr))
				return true
			}

			logger.Warn("Leader join failed", zap.String("error", leaderResp.Error))
			continue
		}

		logger.Warn("Join failed", zap.String("addr", brokerAddr), zap.String("error", resp.Error))
	}

	return false
}

// convertRaftAddrToBrokerAddr converts Raft address to gRPC broker address
func convertRaftAddrToBrokerAddr(raftAddr string) string {
	parts := strings.Split(raftAddr, ":")
	if len(parts) != 2 {
		return ""
	}

	host := parts[0]
	var raftPort int
	if _, err := fmt.Sscanf(parts[1], "%d", &raftPort); err != nil {
		return ""
	}

	// Convert Raft port to broker port, then add 1000 for gRPC
	// e.g., raft:19092 -> broker:9092 -> gRPC:10092
	brokerPort := raftPort - 10000
	if brokerPort <= 0 {
		return ""
	}

	grpcPort := brokerPort + 1000

	return fmt.Sprintf("%s:%d", host, grpcPort)
}

// Stop stops the broker.
func (b *Broker) Stop() error {
	b.mu.Lock()
	if !b.running {
		b.mu.Unlock()
		return nil
	}
	b.running = false
	b.mu.Unlock()

	b.cancel()

	// Update metrics
	metrics.BrokerUp.WithLabelValues(b.nodeID).Set(0)

	// Stop metrics server
	if b.metricsServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := b.metricsServer.Shutdown(ctx); err != nil {
			logger.Warn("Failed to gracefully shutdown metrics server", zap.Error(err))
		}
	}

	// Stop the Kafka bridge listener
	if b.kafkaServer != nil {
		if err := b.kafkaServer.Close(); err != nil {
			logger.Warn("Failed to close kafka bridge", zap.Error(err))
		}
	}

	// Stop gRPC server
	if b.grpcServer != nil {
		b.grpcServer.GracefulStop()
	}

	// Stop network server first to stop accepting new requests
	if err := b.server.Stop(); err != nil {
		return fmt.Errorf("failed to stop network server: %w", err)
	}

	// Stop new core infrastructure components
	if err := b.replicationManager.Stop(); err != nil {
		return fmt.Errorf("failed to stop replication manager: %w", err)
	}

	if err := b.consumerGroupCoordinator.Stop(); err != nil {
		return fmt.Errorf("failed to stop consumer group coordinator: %w", err)
	}

	if err := b.offsetManager.Stop(); err != nil {
		return fmt.Errorf("failed to stop offset manager: %w", err)
	}

	// Stop consensus last to allow other components to clean up
	if b.consensus != nil {
		if err := b.consensus.Close(); err != nil {
			return fmt.Errorf("failed to close consensus: %w", err)
		}
	}

	// Flush and close all partition logs so every acked record is durable
	// before the process exits.
	b.mu.Lock()
	logs := make([]*log.Log, 0, len(b.logs))
	for _, l := range b.logs {
		logs = append(logs, l)
	}
	b.logs = make(map[string]*log.Log)
	b.refreshLogsSnapshotLocked()
	b.mu.Unlock()
	for _, l := range logs {
		if err := l.Close(); err != nil {
			logger.Warn("Failed to close partition log", zap.Error(err))
		}
	}

	return nil
}

// logKey generates a unique key for the logs map based on topic and partition
func logKey(topic string, partition int32) string {
	// Equivalent to fmt.Sprintf("%s-%d", topic, partition) but without the
	// reflection cost — this runs (at least) once per produce and consume.
	return topic + "-" + strconv.FormatInt(int64(partition), 10)
}

// refreshLogsSnapshotLocked rebuilds the lock-free read snapshot from the
// authoritative b.logs map. Caller must hold b.mu (read or write).
func (b *Broker) refreshLogsSnapshotLocked() {
	snap := make(map[string]*log.Log, len(b.logs))
	for k, v := range b.logs {
		snap[k] = v
	}
	b.logsSnapshot.Store(&snap)
}

// refreshLogsSnapshot rebuilds the lock-free read snapshot under b.mu.
func (b *Broker) refreshLogsSnapshot() {
	b.mu.RLock()
	defer b.mu.RUnlock()
	b.refreshLogsSnapshotLocked()
}

// logsSnapshotRefreshLoop periodically reconciles the lock-free snapshot with
// the authoritative map, picking up deletions made outside broker.go (the
// deleted-topic janitor mutates b.logs directly under b.mu).
func (b *Broker) logsSnapshotRefreshLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			b.refreshLogsSnapshot()
		}
	}
}

// snapshotLog returns the log for key from the lock-free snapshot, with the
// legacy topic-only fallback for partition 0. Only positive hits are
// trusted: a miss returns (nil, false) and callers must consult the
// authoritative map under b.mu (the snapshot may trail a concurrent create
// by one atomic store).
func (b *Broker) snapshotLog(topic, key string, partition int32) (*log.Log, bool) {
	snapPtr := b.logsSnapshot.Load()
	if snapPtr == nil {
		return nil, false
	}
	snap := *snapPtr
	if l, ok := snap[key]; ok {
		return l, true
	}
	if partition == 0 {
		if l, ok := snap[topic]; ok {
			return l, true
		}
	}
	return nil, false
}

func (b *Broker) getOrCreateLog(topic string) (*log.Log, error) {
	return b.getOrCreateLogForPartition(topic, 0)
}

func (b *Broker) getOrCreateLogForPartition(topic string, partition int32) (*log.Log, error) {
	key := logKey(topic, partition)

	// Hot path: lock-free snapshot lookup, no b.mu.
	if l, ok := b.snapshotLog(topic, key, partition); ok {
		return l, nil
	}

	b.mu.RLock()
	existingLog, ok := b.logs[key]
	b.mu.RUnlock()

	if ok {
		// Present in the authoritative map but missing from the snapshot:
		// refresh so the next lookup takes the lock-free path.
		b.refreshLogsSnapshot()
		return existingLog, nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	// Double check if the log was created while we were waiting for the lock
	existingLog, ok = b.logs[key]
	if ok {
		return existingLog, nil
	}

	logDir := filepath.Join(b.logDir, topic, fmt.Sprintf("partition-%d", partition))
	newLog, err := log.NewLogWithConfig(logDir, b.logConfigForTopic(topic))
	if err != nil {
		return nil, fmt.Errorf("failed to create new log: %w", err)
	}

	b.logs[key] = newLog
	b.refreshLogsSnapshotLocked()
	return newLog, nil
}

// logConfigForTopic builds a LogConfig from the topic's replicated config,
// falling back to broker defaults for unset keys.
func (b *Broker) logConfigForTopic(topic string) *log.LogConfig {
	cfg := log.DefaultLogConfig()
	t, ok := b.metadataStore.GetTopic(topic)
	if !ok {
		return cfg
	}
	cfg.SegmentMaxBytes = t.ConfigInt64(metadata.ConfigSegmentBytes, cfg.SegmentMaxBytes)
	cfg.RetentionBytes = t.ConfigInt64(metadata.ConfigRetentionBytes, cfg.RetentionBytes)
	if ms := t.ConfigInt64(metadata.ConfigRetentionMs, -1); ms >= 0 {
		cfg.RetentionAge = time.Duration(ms) * time.Millisecond
	}
	cfg.CleanupPolicy = t.ConfigString(metadata.ConfigCleanupPolicy, cfg.CleanupPolicy)

	// Tiered storage: per-topic opt-in, broker-level remote tier.
	if b.remoteStorage != nil && t.ConfigString(metadata.ConfigRemoteStorageEnable, "false") == "true" {
		cfg.RemoteStorage = b.remoteStorage
		if ms := t.ConfigInt64(metadata.ConfigLocalRetentionMs, -1); ms >= 0 {
			cfg.LocalRetentionAge = time.Duration(ms) * time.Millisecond
		}
		cfg.LocalRetentionBytes = t.ConfigInt64(metadata.ConfigLocalRetentionBytes, 0)
	}
	return cfg
}

// maxMessageBytesForTopic returns the effective message size cap for a topic.
func (b *Broker) maxMessageBytesForTopic(topic string) int {
	if t, ok := b.metadataStore.GetTopic(topic); ok {
		return int(t.ConfigInt64(metadata.ConfigMaxMessageBytes, int64(b.maxMessageBytes)))
	}
	return b.maxMessageBytes
}

// minInsyncReplicasForTopic returns the effective min.insync.replicas.
func (b *Broker) minInsyncReplicasForTopic(topic string) int32 {
	if t, ok := b.metadataStore.GetTopic(topic); ok {
		return int32(t.ConfigInt64(metadata.ConfigMinInsyncReplicas, int64(b.minInsyncReplicas)))
	}
	return b.minInsyncReplicas
}

// ProduceMessage handles message production through Raft consensus.
func (b *Broker) ProduceMessage(topic string, message []byte) (int64, error) {
	return b.ProduceMessageToPartition(topic, 0, message)
}

// ProduceMessageToPartition handles message production to a specific partition
func (b *Broker) ProduceMessageToPartition(topic string, partition int32, message []byte) (int64, error) {
	offset, err := b.ProduceMessageWithAcksToPartition(topic, partition, message, b.defaultAcks, b.defaultTimeoutMs)
	if err == nil {
		logger.LogProducedMessage(topic, partition, offset, len(message))
		b.recordProducedMessage(topic, partition, len(message))
	}
	return offset, err
}

// ProduceMessageWithAcks handles message production with ack configuration (defaults to partition 0)
func (b *Broker) ProduceMessageWithAcks(topic string, message []byte, acks, timeoutMs int32) (int64, error) {
	return b.ProduceMessageWithAcksToPartition(topic, 0, message, acks, timeoutMs)
}

// ProduceMessageWithAcksToPartition handles message production to a specific
// partition. Replication is fetch-based (followers pull from the leader);
// Raft carries only metadata. acks semantics:
//
//	 0/1 — return once the record is in the leader log
//	-1   — return only after the full ISR has replicated the record (the
//	       high-watermark has passed it), enforcing min.insync.replicas
func (b *Broker) ProduceMessageWithAcksToPartition(topic string, partitionID int32, message []byte, acks, timeoutMs int32) (int64, error) {
	return b.ProduceIdempotent(topic, partitionID, message, acks, timeoutMs, "", 0)
}

// ProduceFull implements the network.Broker produce entry point.
func (b *Broker) ProduceFull(topic string, partition int32, message []byte, acks, timeoutMs int32, producerID string, sequence int64) (int64, error) {
	offset, err := b.ProduceIdempotent(topic, partition, message, acks, timeoutMs, producerID, sequence)
	if err == nil {
		logger.LogProducedMessage(topic, partition, offset, len(message))
		b.recordProducedMessage(topic, partition, len(message))
	}
	return offset, err
}

// ProduceIdempotent produces an unkeyed record; see ProduceRecord.
func (b *Broker) ProduceIdempotent(topic string, partitionID int32, message []byte, acks, timeoutMs int32, producerID string, sequence int64) (int64, error) {
	return b.ProduceRecord(topic, partitionID, nil, message, acks, timeoutMs, producerID, sequence)
}

// ProduceRecord is the full produce path: keyed records (the key drives log
// compaction), acks semantics, and optional idempotent producer
// deduplication (producerID non-empty). The message value is stored
// uncompressed (codec 0).
func (b *Broker) ProduceRecord(topic string, partitionID int32, key, message []byte, acks, timeoutMs int32, producerID string, sequence int64) (int64, error) {
	return b.ProduceRecordCompressed(topic, partitionID, key, message, 0, acks, timeoutMs, producerID, sequence)
}

// ProduceRecordCompressed is ProduceRecord for a value that the producer has
// already compressed with the given codec (0=none, 1=gzip, 2=snappy, 3=lz4).
// The compressed bytes are stored verbatim with the codec recorded in the
// record envelope's attrs byte; the broker decompresses when serving
// consumers. The max-message-size check applies to the compressed size,
// since that is what is stored (and replicated).
func (b *Broker) ProduceRecordCompressed(topic string, partitionID int32, key, message []byte, codec, acks, timeoutMs int32, producerID string, sequence int64) (int64, error) {
	return b.produceRecordInternal(topic, partitionID, key, message, codec, acks, timeoutMs, producerID, sequence, "", 0)
}

// ProduceTxnRecord produces a record as part of a transaction identified by
// transactionalID. The producer id IS the transactional id (stable across
// epochs); producerEpoch fences zombie producers — a produce carrying an
// epoch older than the highest one this broker has observed for the id is
// rejected. The produced offset is tracked in the partition's open-
// transaction table, holding the LSO until the coordinator writes a
// commit/abort marker (EndTxn). sequence drives the usual idempotent
// dedup keyed by the transactional id.
//
// SIMPLIFICATION: the partition leader trusts that the client registered the
// partition with the coordinator (AddPartitionsToTxn) before producing;
// membership is not verified on the data path.
func (b *Broker) ProduceTxnRecord(topic string, partitionID int32, key, message []byte, codec, acks, timeoutMs int32, transactionalID string, producerEpoch int32, sequence int64) (int64, error) {
	if transactionalID == "" {
		return 0, fmt.Errorf("transactional id cannot be empty for a transactional produce")
	}
	return b.produceRecordInternal(topic, partitionID, key, message, codec, acks, timeoutMs, transactionalID, sequence, transactionalID, producerEpoch)
}

// produceRecordInternal is the shared produce path. When txnID is non-empty
// the produce is transactional: the epoch is fenced against the highest one
// seen for the producer id and the appended offset is recorded in the open-
// transaction table (pinning the partition's LSO).
func (b *Broker) produceRecordInternal(topic string, partitionID int32, key, message []byte, codec, acks, timeoutMs int32, producerID string, sequence int64, txnID string, producerEpoch int32) (int64, error) {
	if codec < int32(log.CodecNone) || codec > int32(log.CodecLZ4) {
		return 0, fmt.Errorf("invalid compression codec: %d (must be 0-3)", codec)
	}
	// Resolve topic metadata ONCE and derive every per-topic config from it
	// (this path used to call GetTopic up to four times per message).
	topicMeta, exists := b.metadataStore.GetTopic(topic)

	// Max-message-size check: per-topic override when the topic exists,
	// broker default otherwise (ConfigInt64 is nil-receiver safe). Checked
	// before auto-creation so an oversized message never creates a topic.
	if maxBytes := int(topicMeta.ConfigInt64(metadata.ConfigMaxMessageBytes, int64(b.maxMessageBytes))); len(message) > maxBytes {
		return 0, fmt.Errorf("message size %d exceeds max message bytes %d", len(message), maxBytes)
	}
	if acks != 0 && acks != 1 && acks != -1 {
		return 0, fmt.Errorf("invalid acks value: %d", acks)
	}

	// Auto-create topic on first produce.
	if !exists {
		if err := b.CreateTopic(topic, 1); err != nil {
			return 0, fmt.Errorf("failed to auto-create topic %s: %w", topic, err)
		}
		topicMeta, _ = b.metadataStore.GetTopic(topic)
		if topicMeta == nil {
			return 0, fmt.Errorf("topic %s not available yet", topic)
		}
	}

	if partitionID < 0 || partitionID >= topicMeta.NumPartitions {
		return 0, fmt.Errorf("partition %d does not exist for topic %s (has %d partitions)", partitionID, topic, topicMeta.NumPartitions)
	}

	partition, _ := b.metadataStore.GetPartition(topic, partitionID)
	if partition == nil {
		return 0, fmt.Errorf("partition %s-%d metadata not available", topic, partitionID)
	}
	if partition.Leader != b.nodeID {
		return 0, fmt.Errorf("not leader for partition %s-%d (leader is %s)", topic, partitionID, partition.Leader)
	}

	// For acks=all, refuse the write up front if the ISR is already too
	// small — appending first would leave an uncommittable record.
	if acks == -1 {
		isr := b.replicationManager.GetISR(topic, partitionID)
		if isr == nil {
			// Leadership state may not have been reconciled yet (e.g. the
			// topic was just created); sync up before rejecting.
			b.replicationManager.Reconcile()
			isr = b.replicationManager.GetISR(topic, partitionID)
		}
		minISR := int32(topicMeta.ConfigInt64(metadata.ConfigMinInsyncReplicas, int64(b.minInsyncReplicas)))
		if int32(len(isr)) < minISR {
			return 0, fmt.Errorf("not enough in-sync replicas: %d < %d", len(isr), minISR)
		}
	}

	// Zombie fencing for transactional produces: reject epochs older than
	// the highest one this broker has observed for the producer id.
	if txnID != "" {
		if err := b.producerState.checkEpoch(txnID, producerEpoch); err != nil {
			return 0, err
		}
	}

	// Idempotence: answer duplicates with the original offset.
	if producerID != "" {
		dup, dupOffset, err := b.producerState.check(producerID, topic, partitionID, sequence)
		if err != nil {
			return 0, err
		}
		if dup {
			return dupOffset, nil
		}
	}

	plog, err := b.getOrCreateLogForPartition(topic, partitionID)
	if err != nil {
		return 0, fmt.Errorf("failed to get or create log: %w", err)
	}

	attrs := log.AttrsWithCodec(0, byte(codec))
	offset, err := plog.AppendKeyedWithAttrs(key, message, attrs)
	if err != nil && isClosedLogErr(err) {
		// The lock-free snapshot can briefly serve a log that the
		// deleted-topic janitor closed (it mutates b.logs directly). Refresh
		// the snapshot, re-resolve the log and retry once.
		b.refreshLogsSnapshot()
		plog, err = b.getOrCreateLogForPartition(topic, partitionID)
		if err != nil {
			return 0, fmt.Errorf("failed to get or create log: %w", err)
		}
		offset, err = plog.AppendKeyedWithAttrs(key, message, attrs)
	}
	if err != nil {
		return 0, fmt.Errorf("failed to append to log: %w", err)
	}
	b.replicationManager.OnLeaderAppend(topic, partitionID)

	// Track transactional offsets BEFORE waiting for replication, so the LSO
	// holds from the moment the record exists in the leader log.
	if txnID != "" {
		if err := b.txnPartitions.trackProduce(topic, partitionID, txnID, producerEpoch, offset); err != nil {
			return 0, fmt.Errorf("failed to track transactional produce: %w", err)
		}
	}

	if acks == -1 {
		timeout := time.Duration(timeoutMs) * time.Millisecond
		if timeout <= 0 {
			timeout = time.Duration(b.defaultTimeoutMs) * time.Millisecond
		}
		if err := b.replicationManager.WaitForOffset(topic, partitionID, offset, timeout); err != nil {
			// The record is in the leader log but not confirmed by the ISR;
			// the producer must treat this as unacknowledged and may retry
			// (idempotence makes the retry safe).
			return 0, err
		}
	}

	if producerID != "" {
		b.producerState.record(producerID, topic, partitionID, sequence, offset)
	}

	return offset, nil
}

// isClosedLogErr reports whether an append failed because the underlying
// partition log (or its segment file) was closed — which on this path only
// happens when the deleted-topic janitor swept the log out from under a
// stale snapshot read.
func isClosedLogErr(err error) bool {
	return errors.Is(err, os.ErrClosed) || strings.Contains(err.Error(), "log is closed")
}

// producedSeries holds pre-resolved Prometheus series for one
// topic-partition, so the hot produce path increments counters directly
// instead of paying WithLabelValues (label hashing + vec locking) per
// message.
type producedSeries struct {
	messages prometheus.Counter
	size     prometheus.Observer
}

// recordProducedMessage is a cached-series equivalent of
// metrics.RecordProducedMessage.
func (b *Broker) recordProducedMessage(topic string, partition int32, size int) {
	key := logKey(topic, partition)
	v, ok := b.producedMetrics.Load(key)
	if !ok {
		v, _ = b.producedMetrics.LoadOrStore(key, &producedSeries{
			messages: metrics.MessagesProduced.WithLabelValues(topic, strconv.Itoa(int(partition))),
			size:     metrics.MessageSize.WithLabelValues(topic, "produce"),
		})
	}
	s := v.(*producedSeries)
	s.messages.Inc()
	s.size.Observe(float64(size))
}

// decompressValue returns the original value of a stored record: if the
// attrs byte carries a non-zero compression codec the value is decompressed,
// otherwise it is returned as-is. A decompression failure means the record
// is corrupt.
func decompressValue(value []byte, attrs byte) ([]byte, error) {
	codec := log.CodecFromAttrs(attrs)
	if codec == log.CodecNone {
		return value, nil
	}
	c, err := compression.NewCompressor(compression.CompressionType(codec))
	if err != nil {
		return nil, fmt.Errorf("corrupt record: unknown compression codec %d", codec)
	}
	out, err := c.Decompress(value)
	if err != nil {
		return nil, fmt.Errorf("corrupt record: decompression (codec %d) failed: %w", codec, err)
	}
	return out, nil
}

// ConsumeMessage reads a single committed message from the local log. Reads
// never go past the high-watermark, so consumers cannot observe records that
// could still be lost in a leader failover. Compressed values are
// decompressed before being returned.
func (b *Broker) ConsumeMessage(topic string, partition int32, offset int64) ([]byte, error) {
	plog, err := b.getOrCreateLogForPartition(topic, partition)
	if err != nil {
		return nil, fmt.Errorf("failed to get or create log: %w", err)
	}

	hw := b.replicationManager.GetHighWatermark(topic, partition)
	if offset >= hw {
		return nil, fmt.Errorf("offset %d out of range [, %d) (high watermark)", offset, hw)
	}

	// Read whole envelopes so attrs (codec, control, batch) are available;
	// a batch envelope covering the offset is exploded to find the record.
	envelopes, _, err := plog.ReadEnvelopesFrom(offset, 1)
	if err != nil {
		return nil, err
	}
	if len(envelopes) == 0 {
		return nil, log.ErrOffsetCompacted
	}
	records, err := explodeEnvelopes(envelopes)
	if err != nil {
		return nil, fmt.Errorf("corrupt record while consuming %s-%d: %w", topic, partition, err)
	}
	var found *logicalRecord
	for i := range records {
		if records[i].offset == offset {
			found = &records[i]
			break
		}
	}
	if found == nil {
		// Skipped forward past a compaction hole.
		return nil, log.ErrOffsetCompacted
	}

	data, err := decompressValue(found.value, found.attrs)
	if err != nil {
		return nil, fmt.Errorf("while consuming %s-%d offset %d: %w", topic, partition, offset, err)
	}
	logger.LogConsumedMessage(topic, partition, offset, "")
	metrics.RecordConsumedMessage(topic, partition, "", len(data))
	return data, nil
}

// ConsumeBatch reads up to maxBytes of committed messages starting at
// offset. Returns the message values, the partition high-watermark, and an
// error. An offset at or past the HW returns an empty batch (not an error).
// Offsets removed by compaction are skipped, as are transaction control
// records (commit/abort markers). Equivalent to ConsumeBatchIsolation with
// read_uncommitted isolation.
func (b *Broker) ConsumeBatch(topic string, partition int32, offset int64, maxBytes int64) ([][]byte, int64, error) {
	messages, hw, _, err := b.ConsumeBatchIsolation(topic, partition, offset, maxBytes, false)
	return messages, hw, err
}

// ConsumeBatchIsolation reads up to maxBytes of messages starting at offset
// under the requested isolation level. Returns the message values, the
// partition high-watermark, and the last stable offset (always computed).
//
//   - read_uncommitted (readCommitted=false): reads up to the HW, skipping
//     only transaction control records (they are broker-internal).
//   - read_committed (readCommitted=true): reads up to the LSO (so data of
//     open transactions is invisible) and additionally skips offsets that
//     belong to aborted transactions.
func (b *Broker) ConsumeBatchIsolation(topic string, partition int32, offset int64, maxBytes int64, readCommitted bool) ([][]byte, int64, int64, error) {
	messages, hw, lso, _, err := b.ConsumeBatchIsolationNext(topic, partition, offset, maxBytes, readCommitted)
	return messages, hw, lso, err
}

// ConsumeBatchIsolationNext is ConsumeBatchIsolation that additionally
// returns the offset the consumer should resume from: the offset after the
// last record SCANNED (not returned), capped at the visibility limit.
// Transaction control records and — under read_committed — records of
// aborted transactions are filtered out of the batch but still occupy
// offsets, so the resume offset can exceed offset + len(messages); a
// consumer advancing by message count alone would re-fetch (and re-deliver)
// the trailing records of every batch that contains filtered offsets.
func (b *Broker) ConsumeBatchIsolationNext(topic string, partition int32, offset int64, maxBytes int64, readCommitted bool) ([][]byte, int64, int64, int64, error) {
	plog, err := b.getOrCreateLogForPartition(topic, partition)
	if err != nil {
		return nil, 0, 0, offset, fmt.Errorf("failed to get or create log: %w", err)
	}

	hw := b.replicationManager.GetHighWatermark(topic, partition)
	lso := b.txnPartitions.lastStableOffset(topic, partition, hw)
	limit := hw
	var aborted map[int64]bool
	if readCommitted {
		limit = lso
		aborted = b.txnPartitions.abortedSnapshot(topic, partition)
	}
	if offset >= limit {
		return nil, hw, lso, offset, nil
	}
	if maxBytes <= 0 {
		maxBytes = 1024 * 1024
	}

	// Read whole envelopes so each record's true offset and attrs are known
	// (compaction leaves holes; attrs flag control records; batch envelopes
	// span many offsets), explode batches, then return only data records
	// inside [offset, limit).
	envelopes, _, err := plog.ReadEnvelopesFrom(offset, maxBytes)
	if err != nil {
		return nil, hw, lso, offset, err
	}
	records, err := explodeEnvelopes(envelopes)
	if err != nil {
		return nil, hw, lso, offset, fmt.Errorf("while consuming %s-%d: %w", topic, partition, err)
	}
	var messages [][]byte
	next := offset
	for _, rec := range records {
		if rec.offset < offset {
			continue // batch envelope started below the requested offset
		}
		if rec.offset >= limit {
			break
		}
		next = rec.offset + 1
		if log.IsControl(rec.attrs) {
			continue // txn markers never surface to consumers
		}
		if readCommitted && aborted[rec.offset] {
			continue // record belongs to an aborted transaction
		}
		value, derr := decompressValue(rec.value, rec.attrs)
		if derr != nil {
			return messages, hw, lso, next, fmt.Errorf("while consuming %s-%d offset %d: %w", topic, partition, rec.offset, derr)
		}
		messages = append(messages, value)
		metrics.RecordConsumedMessage(topic, partition, "", len(value))
	}
	return messages, hw, lso, next, nil
}

// GetBrokers returns broker metadata for network interface
func (b *Broker) GetBrokers() []network.BrokerMetadata {
	brokers := b.metadataStore.GetBrokers()
	result := make([]network.BrokerMetadata, len(brokers))
	for i, broker := range brokers {
		result[i] = network.BrokerMetadata{
			ID:   broker.ID,
			Addr: broker.Addr,
			Rack: broker.Rack,
		}
	}
	return result
}

// GetTopics returns the list of topics in the cluster.
func (b *Broker) GetTopics() []string {
	topics := b.metadataStore.GetTopics()
	topicNames := make([]string, len(topics))
	for i, topic := range topics {
		topicNames[i] = topic.Name
	}
	return topicNames
}

// GetPartitions returns partition metadata for network interface
func (b *Broker) GetPartitions(topicName string) []network.PartitionMetadata {
	partitions := b.metadataStore.GetPartitions(topicName)
	topic, exists := b.metadataStore.GetTopic(topicName)

	result := make([]network.PartitionMetadata, len(partitions))
	for i, partition := range partitions {
		result[i] = network.PartitionMetadata{
			ID:          partition.ID,
			Leader:      partition.Leader,
			Replicas:    partition.Replicas,
			ISR:         partition.ISR,
			LeaderEpoch: partition.LeaderEpoch,
		}
		if exists {
			result[i].NumPartitions = topic.NumPartitions
			result[i].ReplicationFactor = topic.ReplicationFactor
		}
	}
	return result
}

// CreateTopic creates a new topic with the default replication factor.
func (b *Broker) CreateTopic(topicName string, numPartitions int32) error {
	return b.CreateTopicWithReplication(topicName, numPartitions, b.defaultReplicationFactor)
}

// CreateTopicWithReplication creates a topic, spreading partition replicas
// and leadership round-robin across live brokers. The creation is routed
// through Raft so every broker observes the same assignment; if this broker
// is not the controller, the request is forwarded.
func (b *Broker) CreateTopicWithReplication(topicName string, numPartitions, replicationFactor int32) error {
	if topicName == "" {
		return fmt.Errorf("topic name cannot be empty")
	}
	if numPartitions < 1 {
		numPartitions = 1
	}
	if replicationFactor < 1 {
		replicationFactor = 1
	}
	if _, exists := b.metadataStore.GetTopic(topicName); exists {
		return nil // idempotent
	}

	// Standalone mode (no consensus or no leader yet): apply locally.
	if b.consensus == nil || string(b.consensus.GetLeader()) == "" {
		return b.applyTopicLocally(topicName, numPartitions, replicationFactor)
	}

	if !b.consensus.IsLeader() {
		controllerAddr := b.controllerGRPCAddr()
		if controllerAddr == "" {
			return fmt.Errorf("no controller available to create topic %s", topicName)
		}
		return b.replicationManager.brokerClient.CreateTopicOnBroker(controllerAddr, topicName, numPartitions, replicationFactor)
	}

	topic, partitions := b.placeTopic(topicName, numPartitions, replicationFactor)

	topicCmd, err := metadata.NewCommand("add_topic", topic)
	if err != nil {
		return err
	}
	if err := b.consensus.Apply(topicCmd.ToBytes()); err != nil {
		return fmt.Errorf("failed to replicate topic creation: %w", err)
	}
	for _, p := range partitions {
		cmd, err := metadata.NewCommand("add_partition", p)
		if err != nil {
			return err
		}
		if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
			return fmt.Errorf("failed to replicate partition creation: %w", err)
		}
	}
	return nil
}

// CreateTopicWithConfig is CreateTopicWithReplication with per-topic config
// overrides (validated via metadata.ValidateTopicConfig). The config is set
// on the Topic before the Raft apply so every broker observes it. When this
// broker is not the controller the request is forwarded to the controller's
// CLIENT port over the wire protocol (the gRPC CreateTopic forward path does
// not carry config), so the controller applies the config itself.
func (b *Broker) CreateTopicWithConfig(topicName string, numPartitions, replicationFactor int32, config map[string]string) error {
	if err := metadata.ValidateTopicConfig(config); err != nil {
		return err
	}
	if len(config) == 0 {
		return b.CreateTopicWithReplication(topicName, numPartitions, replicationFactor)
	}
	if topicName == "" {
		return fmt.Errorf("topic name cannot be empty")
	}
	if numPartitions < 1 {
		numPartitions = 1
	}
	if replicationFactor < 1 {
		replicationFactor = 1
	}
	if _, exists := b.metadataStore.GetTopic(topicName); exists {
		return nil // idempotent
	}

	// Standalone mode (no consensus or no leader yet): apply locally.
	if b.consensus == nil || string(b.consensus.GetLeader()) == "" {
		topic, partitions := b.placeTopic(topicName, numPartitions, replicationFactor)
		topic.Config = config
		b.metadataStore.AddTopic(topic)
		for _, p := range partitions {
			b.metadataStore.AddPartition(p)
			if p.Leader == b.nodeID {
				if _, err := b.getOrCreateLogForPartition(topicName, p.ID); err != nil {
					return fmt.Errorf("failed to create log for topic %s partition %d: %w", topicName, p.ID, err)
				}
			}
		}
		b.replicationManager.Reconcile()
		return nil
	}

	if !b.consensus.IsLeader() {
		// Forward to the controller over the client wire protocol: its
		// network server routes the request back into CreateTopicWithConfig
		// on the controller, preserving the config map.
		return b.forwardCreateTopicWithConfig(topicName, numPartitions, replicationFactor, config)
	}

	topic, partitions := b.placeTopic(topicName, numPartitions, replicationFactor)
	topic.Config = config

	topicCmd, err := metadata.NewCommand("add_topic", topic)
	if err != nil {
		return err
	}
	if err := b.consensus.Apply(topicCmd.ToBytes()); err != nil {
		return fmt.Errorf("failed to replicate topic creation: %w", err)
	}
	for _, p := range partitions {
		cmd, err := metadata.NewCommand("add_partition", p)
		if err != nil {
			return err
		}
		if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
			return fmt.Errorf("failed to replicate partition creation: %w", err)
		}
	}
	return nil
}

// forwardCreateTopicWithConfig sends a config-carrying CreateTopicRequest to
// the controller's client port (derived from the gRPC-port convention:
// client = gRPC - 1000) over the length-prefixed protobuf wire protocol.
func (b *Broker) forwardCreateTopicWithConfig(topicName string, numPartitions, replicationFactor int32, config map[string]string) error {
	grpcAddr := b.controllerGRPCAddr()
	if grpcAddr == "" {
		return fmt.Errorf("no controller available to create topic %s", topicName)
	}
	host, port, ok := splitHostPort(grpcAddr)
	if !ok || port-1000 <= 0 {
		return fmt.Errorf("cannot derive controller client address from %s", grpcAddr)
	}
	clientAddr := fmt.Sprintf("%s:%d", host, port-1000)

	conn, err := net.DialTimeout("tcp", clientAddr, 5*time.Second)
	if err != nil {
		return fmt.Errorf("failed to connect to controller %s: %w", clientAddr, err)
	}
	defer conn.Close()

	reqBuf, err := proto.Marshal(&gofkav1.Request{
		Value: &gofkav1.Request_CreateTopicRequest{
			CreateTopicRequest: &gofkav1.CreateTopicRequest{
				TopicName:         topicName,
				NumPartitions:     numPartitions,
				ReplicationFactor: replicationFactor,
				Config:            config,
			},
		},
	})
	if err != nil {
		return err
	}
	deadline := time.Now().Add(10 * time.Second)
	conn.SetDeadline(deadline)
	if err := binary.Write(conn, binary.BigEndian, uint32(len(reqBuf))); err != nil {
		return fmt.Errorf("failed to forward create-topic request: %w", err)
	}
	if _, err := conn.Write(reqBuf); err != nil {
		return fmt.Errorf("failed to forward create-topic request: %w", err)
	}

	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, lenBuf); err != nil {
		return fmt.Errorf("failed to read create-topic response: %w", err)
	}
	respBuf := make([]byte, binary.BigEndian.Uint32(lenBuf))
	if _, err := io.ReadFull(conn, respBuf); err != nil {
		return fmt.Errorf("failed to read create-topic response: %w", err)
	}
	resp := &gofkav1.Response{}
	if err := proto.Unmarshal(respBuf, resp); err != nil {
		return fmt.Errorf("failed to unmarshal create-topic response: %w", err)
	}
	ctResp, ok2 := resp.Value.(*gofkav1.Response_CreateTopicResponse)
	if !ok2 {
		return fmt.Errorf("unexpected response type %T forwarding create topic", resp.Value)
	}
	if !ctResp.CreateTopicResponse.Success {
		return fmt.Errorf("create topic with config failed: %s", ctResp.CreateTopicResponse.Message)
	}
	return nil
}

// placeTopic computes the replica assignment for a new topic over the
// currently registered brokers, capping the replication factor at the
// cluster size. When brokers span more than one distinct rack, the broker
// ordering alternates racks so consecutive replicas of every partition land
// on different racks (Kafka-style rack-aware placement).
func (b *Broker) placeTopic(topicName string, numPartitions, replicationFactor int32) (*metadata.Topic, []*metadata.Partition) {
	brokerIDs := rackAlternatingBrokerOrder(b.metadataStore.GetBrokers())
	if len(brokerIDs) == 0 {
		brokerIDs = []string{b.nodeID}
	}
	if int(replicationFactor) > len(brokerIDs) {
		replicationFactor = int32(len(brokerIDs))
	}

	topic := &metadata.Topic{
		Name:              topicName,
		NumPartitions:     numPartitions,
		ReplicationFactor: replicationFactor,
	}
	return topic, assignPartitionReplicas(topicName, numPartitions, replicationFactor, brokerIDs)
}

// rackAlternatingBrokerOrder returns the broker IDs ordered for round-robin
// replica placement. When at most one distinct rack value exists (including
// the all-empty, rackless case) the order is simply the sorted broker IDs —
// the historical behavior. When several racks exist, racks are sorted, broker
// IDs are sorted within each rack, and the result interleaves them
// rack-by-rack (rack0[0], rack1[0], ..., rack0[1], rack1[1], ...; exhausted
// racks are skipped). With balanced racks every window of size
// rf <= rackCount over this ring covers rf distinct racks, so consecutive
// replicas always land on different racks; with unbalanced racks replicas are
// still spread across racks as evenly as possible. The ordering is fully
// deterministic.
func rackAlternatingBrokerOrder(brokers []*metadata.Broker) []string {
	byRack := make(map[string][]string)
	for _, br := range brokers {
		byRack[br.Rack] = append(byRack[br.Rack], br.ID)
	}

	if len(byRack) <= 1 {
		ids := make([]string, 0, len(brokers))
		for _, br := range brokers {
			ids = append(ids, br.ID)
		}
		sort.Strings(ids)
		return ids
	}

	racks := make([]string, 0, len(byRack))
	for rack := range byRack {
		racks = append(racks, rack)
		sort.Strings(byRack[rack])
	}
	sort.Strings(racks)

	ordered := make([]string, 0, len(brokers))
	for depth := 0; len(ordered) < len(brokers); depth++ {
		for _, rack := range racks {
			if ids := byRack[rack]; depth < len(ids) {
				ordered = append(ordered, ids[depth])
			}
		}
	}
	return ordered
}

// assignPartitionReplicas spreads partitions round-robin over an ordered
// broker ring: partition i gets replicas order[i], order[i+1], ...,
// order[i+rf-1] (mod len). Leadership rotates with the partition index.
func assignPartitionReplicas(topicName string, numPartitions, replicationFactor int32, order []string) []*metadata.Partition {
	partitions := make([]*metadata.Partition, 0, numPartitions)
	for i := int32(0); i < numPartitions; i++ {
		replicas := make([]string, 0, replicationFactor)
		for j := int32(0); j < replicationFactor; j++ {
			replicas = append(replicas, order[(int(i)+int(j))%len(order)])
		}
		partitions = append(partitions, &metadata.Partition{
			TopicName:   topicName,
			ID:          i,
			Leader:      replicas[0],
			Replicas:    replicas,
			LeaderEpoch: 0,
			ISR:         append([]string(nil), replicas...),
		})
	}
	return partitions
}

func (b *Broker) applyTopicLocally(topicName string, numPartitions, replicationFactor int32) error {
	topic, partitions := b.placeTopic(topicName, numPartitions, replicationFactor)
	b.metadataStore.AddTopic(topic)
	for _, p := range partitions {
		b.metadataStore.AddPartition(p)
		if p.Leader == b.nodeID {
			if _, err := b.getOrCreateLogForPartition(topicName, p.ID); err != nil {
				return fmt.Errorf("failed to create log for topic %s partition %d: %w", topicName, p.ID, err)
			}
		}
	}
	b.replicationManager.Reconcile()
	return nil
}

// CreatePartition creates a new partition for a topic.
func (b *Broker) CreatePartition(topicName string, partitionID int32, leader string, replicas []string) error {
	partition := &metadata.Partition{
		TopicName: topicName,
		ID:        partitionID,
		Leader:    leader,
		Replicas:  replicas,
	}
	cmd, err := metadata.NewCommand("add_partition", partition)
	if err != nil {
		return err
	}
	cmdBytes := cmd.ToBytes()
	if cmdBytes == nil {
		return fmt.Errorf("failed to serialize partition command")
	}
	return b.consensus.Apply(cmdBytes)
}

// cleanupRaftState removes existing Raft state for clean bootstrap
func (b *Broker) cleanupRaftState() error {
	logger.Debug("Cleaning up existing broker Raft state")

	// Remove existing database files
	dbFiles := []string{
		filepath.Join(b.raftDir, "raft.db"),
		filepath.Join(b.raftDir, "stable.db"),
	}

	for _, dbFile := range dbFiles {
		if err := os.Remove(dbFile); err != nil && !os.IsNotExist(err) {
			logger.Warn("Could not remove Raft DB file", zap.String("file", dbFile), zap.Error(err))
		} else if err == nil {
			logger.Debug("Removed Raft DB file", zap.String("file", dbFile))
		}
	}

	// Clean existing snapshots but keep the directory
	snapshotDir := filepath.Join(b.raftDir, "snapshots")
	if err := os.RemoveAll(snapshotDir); err != nil && !os.IsNotExist(err) {
		logger.Warn("Could not remove snapshots directory", zap.Error(err))
	} else if err == nil {
		logger.Debug("Removed snapshots directory contents")
	}
	// Recreate the snapshots directory
	if err := os.MkdirAll(snapshotDir, 0755); err != nil {
		logger.Warn("Could not recreate snapshots directory", zap.Error(err))
	}

	return nil
}

// GetOffsetManager returns the offset manager
func (b *Broker) GetOffsetManager() *OffsetManager {
	return b.offsetManager
}

// GetConsumerGroupCoordinator returns the consumer group coordinator
func (b *Broker) GetConsumerGroupCoordinator() *ConsumerGroupCoordinator {
	return b.consumerGroupCoordinator
}

// GetReplicationManager returns the replication manager
func (b *Broker) GetReplicationManager() *ReplicaManager {
	return b.replicationManager
}

// Consensus exposes the broker's Raft consensus (controller identity, peer
// membership, applied index). Used by multi-node integration tests and
// operational tooling to observe cluster state.
func (b *Broker) Consensus() *kraft.Consensus {
	return b.consensus
}

// GetLog returns a log for a specific topic and partition
func (b *Broker) GetLog(topic string, partition int32) *log.Log {
	return b.getLog(topic, partition)
}

// getLog is an internal helper method for getting a log without exposing the broker
func (b *Broker) getLog(topic string, partition int32) *log.Log {
	key := logKey(topic, partition)

	// Hot path: lock-free snapshot lookup (this runs on every HW advance).
	if l, ok := b.snapshotLog(topic, key, partition); ok {
		return l
	}

	b.mu.RLock()
	defer b.mu.RUnlock()

	if log, ok := b.logs[key]; ok {
		return log
	}
	// Fallback to legacy topic-only key for backwards compatibility
	if partition == 0 {
		return b.logs[topic]
	}
	return nil
}

// Protocol adapter methods to avoid import cycles

// GetProtocolBrokers returns brokers in protocol format
func (b *Broker) GetProtocolBrokers() []protocol.BrokerMetadata {
	brokers := b.GetBrokers()
	result := make([]protocol.BrokerMetadata, len(brokers))
	for i, broker := range brokers {
		result[i] = protocol.BrokerMetadata{
			ID:   broker.ID,
			Addr: broker.Addr,
		}
	}
	return result
}

// GetProtocolPartitions returns partitions in protocol format
func (b *Broker) GetProtocolPartitions(topicName string) []protocol.PartitionMetadata {
	partitions := b.GetPartitions(topicName)
	result := make([]protocol.PartitionMetadata, len(partitions))
	for i, partition := range partitions {
		result[i] = protocol.PartitionMetadata{
			ID:                partition.ID,
			Leader:            partition.Leader,
			Replicas:          partition.Replicas,
			NumPartitions:     partition.NumPartitions,
			ReplicationFactor: partition.ReplicationFactor,
		}
	}
	return result
}

// GetProtocolOffsetManager returns offset manager as protocol interface
func (b *Broker) GetProtocolOffsetManager() protocol.OffsetManagerInterface {
	return b.offsetManager
}

// GetProtocolConsumerGroupCoordinator returns consumer group coordinator as protocol interface
func (b *Broker) GetProtocolConsumerGroupCoordinator() protocol.ConsumerGroupCoordinatorInterface {
	return b.consumerGroupCoordinator
}

// GetBinaryProtocolHandler returns the binary protocol handler
func (b *Broker) GetBinaryProtocolHandler() network.BinaryProtocolHandler {
	return &protocolHandlerWrapper{broker: b}
}

// GetOffsetManagerForNetwork exposes the offset manager to the network server.
func (b *Broker) GetOffsetManagerForNetwork() network.OffsetManager {
	return b.offsetManager
}

// GetConsumerGroupCoordinatorForNetwork exposes the group coordinator to the
// network server, adapting the protocol-package return types.
func (b *Broker) GetConsumerGroupCoordinatorForNetwork() network.ConsumerGroupCoordinator {
	return &networkCoordinatorAdapter{c: b.consumerGroupCoordinator}
}

// networkCoordinatorAdapter bridges ConsumerGroupCoordinator (which returns
// protocol.ConsumerGroupInterface) to the network package's interface.
type networkCoordinatorAdapter struct {
	c *ConsumerGroupCoordinator
}

func (a *networkCoordinatorAdapter) JoinGroup(groupID, memberID, clientID, clientHost string, sessionTimeout int32, subscriptions []string) (network.ConsumerGroupResult, error) {
	g, err := a.c.JoinGroup(groupID, memberID, clientID, clientHost, sessionTimeout, subscriptions)
	if err != nil {
		return nil, err
	}
	return g, nil
}

func (a *networkCoordinatorAdapter) SyncGroup(groupID, memberID string, generation int32) (network.ConsumerGroupResult, error) {
	g, err := a.c.SyncGroup(groupID, memberID, generation)
	if err != nil {
		return nil, err
	}
	return g, nil
}

func (a *networkCoordinatorAdapter) Heartbeat(groupID, memberID string, generation int32) error {
	return a.c.Heartbeat(groupID, memberID, generation)
}

func (a *networkCoordinatorAdapter) LeaveGroup(groupID, memberID string) error {
	return a.c.LeaveGroup(groupID, memberID)
}

// protocolHandlerWrapper wraps the protocol handler to avoid import cycles
type protocolHandlerWrapper struct {
	broker *Broker
}

func (w *protocolHandlerWrapper) HandleRequest(reader io.Reader, writer io.Writer) error {
	// Read all the data from the reader (the network server already consumed the size)
	// The reader contains: size(4) + actual message
	var size int32
	if err := binary.Read(reader, binary.BigEndian, &size); err != nil {
		return fmt.Errorf("failed to read size: %w", err)
	}

	msgBuf := make([]byte, size)
	if _, err := io.ReadFull(reader, msgBuf); err != nil {
		return fmt.Errorf("failed to read message: %w", err)
	}

	// Use the wrapper to handle the request
	wrapper := protocol.NewRequestHandlerWrapper(w.broker)
	response, err := wrapper.HandleRequestWithoutSize(msgBuf)
	if err != nil {
		logger.Error("Protocol handler error", zap.Error(err))
		return err
	}

	// Write the response (already has size prefix)
	if _, err := writer.Write(response); err != nil {
		return fmt.Errorf("failed to write response: %w", err)
	}

	return nil
}

// registerHealthCheckers registers all health check components
func (b *Broker) registerHealthCheckers() {
	// Register broker health checker
	b.healthService.RegisterComponent("broker", &health.BrokerHealthChecker{
		BrokerID: b.nodeID,
		IsLeader: func() bool {
			if b.consensus != nil {
				return b.consensus.IsLeader()
			}
			return false
		},
		TopicCount: func() int {
			return len(b.GetTopics())
		},
		GetState: func() string {
			if !b.running {
				return "stopped"
			}
			if b.consensus != nil && b.consensus.IsLeader() {
				return "leader"
			}
			return "follower"
		},
	})

	// Register Raft health checker if consensus is available
	if b.consensus != nil {
		b.healthService.RegisterComponent("raft", &health.RaftHealthChecker{
			NodeID: b.nodeID,
			GetState: func() string {
				return b.consensus.State()
			},
			GetTerm: func() uint64 {
				return b.consensus.Term()
			},
			GetLeader: func() string {
				return string(b.consensus.GetLeader())
			},
			GetPeerCount: func() int {
				return b.consensus.PeerCount()
			},
		})
	}

	// Register storage health checker
	b.healthService.RegisterComponent("storage", &health.StorageHealthChecker{
		GetDiskUsage: func() (used, total uint64) {
			return diskUsage(b.logDir)
		},
		GetSegmentCount: func() int {
			count := 0
			for _, log := range b.logs {
				if log != nil {
					count++
				}
			}
			return count
		},
		GetOldestOffset: func() int64 {
			return 0
		},
		GetLatestOffset: func() int64 {
			b.mu.RLock()
			defer b.mu.RUnlock()
			var maxOffset int64
			for _, l := range b.logs {
				if l == nil {
					continue
				}
				if leo := l.GetLogEndOffset(); leo > maxOffset {
					maxOffset = leo
				}
			}
			return maxOffset
		},
	})
}

// startMetricsServer starts the HTTP server for metrics and health endpoints
func (b *Broker) startMetricsServer() error {
	mux := http.NewServeMux()

	// Prometheus metrics endpoint
	mux.Handle("/metrics", promhttp.Handler())

	// Health check endpoints
	mux.HandleFunc("/health", b.healthService.HTTPHandler())
	mux.HandleFunc("/health/live", health.LivenessHandler())
	mux.HandleFunc("/health/ready", b.healthService.ReadinessHandler())

	// Metrics port = broker port + 2000 (gRPC uses +1000)
	metricsPort := 8080
	if b.addr != "" && strings.Contains(b.addr, ":") {
		parts := strings.Split(b.addr, ":")
		if len(parts) == 2 {
			if port, err := strconv.Atoi(parts[1]); err == nil {
				metricsPort = port + 2000
			}
		}
	}

	b.metricsServer = &http.Server{
		Addr:    fmt.Sprintf(":%d", metricsPort),
		Handler: mux,
	}

	go func() {
		logger.Info("Starting metrics server", zap.Int("port", metricsPort))
		if err := b.metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("Metrics server error", zap.Error(err))
		}
	}()

	return nil
}
