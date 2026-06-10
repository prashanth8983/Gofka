package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/prashanth8983/gofka/pkg/broker"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/security"
	"go.uber.org/zap"
)

// version is the broker release version. Override at build time with:
//
//	go build -ldflags "-X main.version=<version>" ./cmd/gofka-broker
var version = "1.0.0-rc1"

func main() {
	var nodeID string
	var addr string
	var logDir string
	var raftAddr string
	var raftDir string
	var peers string
	var bootstrap bool
	var logLevel string
	var logEncoding string
	var minInsyncReplicas int
	var replicationFactor int
	var rack string
	var tlsCert, tlsKey, tlsCA string
	var tlsRequireClientCert bool
	var usersFile string

	flag.StringVar(&nodeID, "node.id", "gofka-1", "Node ID")
	flag.StringVar(&addr, "addr", ":9092", "Broker address")
	flag.StringVar(&logDir, "log.dir", "/tmp/gofka/logs", "Log directory")
	flag.StringVar(&raftAddr, "raft.addr", ":19092", "Raft address")
	flag.StringVar(&raftDir, "raft.dir", "/tmp/gofka/raft", "Raft directory")
	flag.StringVar(&peers, "peers", "", "Comma-separated list of peer addresses")
	flag.BoolVar(&bootstrap, "bootstrap", false, "Bootstrap the cluster")
	flag.StringVar(&logLevel, "log.level", "info", "Log level: debug, info, warn, error")
	flag.StringVar(&logEncoding, "log.encoding", "console", "Log encoding: json, console")
	flag.IntVar(&minInsyncReplicas, "min.insync.replicas", 1, "Minimum ISR size for acks=all produces")
	flag.IntVar(&replicationFactor, "default.replication.factor", 1, "Replication factor for auto-created topics")
	flag.StringVar(&rack, "rack", "", "Broker rack / failure domain (enables rack-aware replica placement and follower fetch)")
	flag.StringVar(&tlsCert, "tls.cert", "", "TLS certificate file (enables TLS for client and gRPC listeners)")
	flag.StringVar(&tlsKey, "tls.key", "", "TLS private key file")
	flag.StringVar(&tlsCA, "tls.ca", "", "CA certificate for verifying peers")
	flag.BoolVar(&tlsRequireClientCert, "tls.client.auth", false, "Require client certificates (mutual TLS)")
	flag.StringVar(&usersFile, "sasl.users", "", "Users JSON file; enables SASL (PLAIN/SCRAM-SHA-256) authentication and ACLs")
	var produceByteRate, fetchByteRate int64
	flag.Int64Var(&produceByteRate, "quota.produce.bytes", 0, "Per-principal produce byte rate per second (0 = unlimited)")
	flag.Int64Var(&fetchByteRate, "quota.fetch.bytes", 0, "Per-principal fetch byte rate per second (0 = unlimited)")
	var kafkaAddr, remoteStorageDir string
	flag.StringVar(&kafkaAddr, "kafka.addr", "", "Kafka wire-protocol listener address (e.g. :9095); empty = disabled")
	flag.StringVar(&remoteStorageDir, "remote.storage.dir", "", "Directory backing the tiered-storage remote tier; empty = disabled")
	showVersion := flag.Bool("version", false, "Print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("gofka-broker %s\n", version)
		os.Exit(0)
	}

	// Initialize logger before anything else so all components use the right level
	logger.Init(logger.Config{
		Level:      logLevel,
		Encoding:   logEncoding,
		OutputPath: "stdout",
		Component:  fmt.Sprintf("broker-%s", nodeID),
	})

	logger.Info("Gofka Broker starting",
		zap.String("node_id", nodeID),
		zap.String("addr", addr),
		zap.String("raft_addr", raftAddr),
		zap.String("rack", rack),
		zap.Bool("bootstrap", bootstrap),
		zap.String("log_level", logLevel),
	)

	// Create broker
	b, err := broker.NewBrokerWithConfig(&broker.Config{
		NodeID:                   nodeID,
		Addr:                     addr,
		LogDir:                   logDir,
		RaftAddr:                 raftAddr,
		RaftDir:                  raftDir,
		Rack:                     rack,
		MinInsyncReplicas:        int32(minInsyncReplicas),
		DefaultReplicationFactor: int32(replicationFactor),
		TLS: security.TLSOptions{
			CertFile:          tlsCert,
			KeyFile:           tlsKey,
			CAFile:            tlsCA,
			RequireClientCert: tlsRequireClientCert,
		},
		UsersFile:       usersFile,
		ProduceByteRate:  produceByteRate,
		FetchByteRate:    fetchByteRate,
		KafkaAddr:        kafkaAddr,
		RemoteStorageDir: remoteStorageDir,
	})
	if err != nil {
		logger.Fatal("Failed to create broker", zap.Error(err))
	}

	// Parse peers and filter out empty strings
	var peerList []string
	if peers != "" {
		for _, peer := range strings.Split(peers, ",") {
			if strings.TrimSpace(peer) != "" {
				peerList = append(peerList, strings.TrimSpace(peer))
			}
		}
	}

	// Start broker
	if err := b.Start(bootstrap, peerList); err != nil {
		logger.Fatal("Failed to start broker", zap.Error(err))
	}

	logger.Info("Broker started", zap.String("addr", addr))

	// Wait for shutdown signal
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigChan:
		logger.Info("Received shutdown signal", zap.String("signal", sig.String()))
	case <-ctx.Done():
		logger.Info("Context cancelled, shutting down")
	}

	// Stop broker
	if err := b.Stop(); err != nil {
		logger.Error("Error stopping broker", zap.Error(err))
	}

	logger.Info("Broker stopped")
}
