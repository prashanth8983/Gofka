package broker

import (
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"strconv"

	"github.com/prashanth8983/gofka/pkg/kafkabridge"
	logpkg "github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/logger"
	"go.uber.org/zap"
)

// kafkaBackend adapts *Broker to the Kafka wire-protocol bridge, letting
// real Kafka clients produce and consume against this broker (single-node
// view: the bridge advertises this broker as leader of everything it hosts).
type kafkaBackend struct {
	b    *Broker
	host string
	port int32
}

// kafkaNodeID derives a stable non-negative int32 node ID from the broker's
// string node ID (Kafka identifies brokers by int32).
func kafkaNodeID(nodeID string) int32 {
	h := fnv.New32a()
	h.Write([]byte(nodeID))
	return int32(h.Sum32() & 0x7FFFFFFF)
}

func (a *kafkaBackend) BrokerInfo() (int32, string, int32) {
	return kafkaNodeID(a.b.nodeID), a.host, a.port
}

func (a *kafkaBackend) Topics() []kafkabridge.TopicInfo {
	node := kafkaNodeID(a.b.nodeID)
	topics := a.b.metadataStore.GetTopics()
	out := make([]kafkabridge.TopicInfo, 0, len(topics))
	for _, t := range topics {
		out = append(out, kafkabridge.TopicInfo{
			Name:       t.Name,
			Partitions: t.NumPartitions,
			LeaderID:   node,
		})
	}
	return out
}

func (a *kafkaBackend) EnsureTopic(name string) error {
	return a.b.CreateTopic(name, 1)
}

func (a *kafkaBackend) Produce(topic string, partition int32, key, value []byte) (int64, error) {
	return a.b.ProduceRecord(topic, partition, key, value, 1, 5000, "", 0)
}

func (a *kafkaBackend) Fetch(topic string, partition int32, offset int64, maxBytes int32) ([]kafkabridge.Record, int64, error) {
	hw := a.b.replicationManager.GetHighWatermark(topic, partition)
	plog := a.b.getLog(topic, partition)
	if plog == nil {
		return nil, 0, kafkabridge.ErrUnknownTopicOrPartition
	}
	if offset >= hw {
		return nil, hw, nil
	}
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	envelopes, _, err := plog.ReadBatch(offset, int64(maxBytes))
	if err != nil {
		if errors.Is(err, logpkg.ErrOffsetCompacted) {
			return nil, hw, nil
		}
		return nil, hw, err
	}
	records := make([]kafkabridge.Record, 0, len(envelopes))
	for _, env := range envelopes {
		recOffset, attrs, recKey, recValue, derr := logpkg.DecodeRecordWithAttrs(env)
		if derr != nil {
			return records, hw, derr
		}
		if recOffset >= hw {
			break
		}
		if logpkg.IsControl(attrs) {
			continue // transaction markers are internal, never client-visible
		}
		recValue, derr = decompressValue(recValue, attrs)
		if derr != nil {
			return records, hw, derr
		}
		records = append(records, kafkabridge.Record{Offset: recOffset, Key: recKey, Value: recValue})
	}
	return records, hw, nil
}

func (a *kafkaBackend) EarliestOffset(topic string, partition int32) (int64, error) {
	plog := a.b.getLog(topic, partition)
	if plog == nil {
		return 0, kafkabridge.ErrUnknownTopicOrPartition
	}
	return plog.GetBaseOffset(), nil
}

func (a *kafkaBackend) LatestOffset(topic string, partition int32) (int64, error) {
	if plog := a.b.getLog(topic, partition); plog == nil {
		return 0, kafkabridge.ErrUnknownTopicOrPartition
	}
	return a.b.replicationManager.GetHighWatermark(topic, partition), nil
}

// startKafkaBridge starts the Kafka wire-protocol listener when configured.
func (b *Broker) startKafkaBridge(addr string) error {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid kafka listener address %q: %w", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return fmt.Errorf("invalid kafka listener port %q: %w", portStr, err)
	}
	if host == "" {
		// Advertise the broker's client host when one is configured,
		// otherwise loopback.
		if h, _, err := net.SplitHostPort(b.addr); err == nil && h != "" {
			host = h
		} else {
			host = "127.0.0.1"
		}
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on kafka address %s: %w", addr, err)
	}

	srv := kafkabridge.NewServer(&kafkaBackend{b: b, host: host, port: int32(port)})
	b.kafkaServer = srv
	go func() {
		logger.Info("Kafka protocol bridge listening", zap.String("addr", addr))
		if err := srv.Serve(ln); err != nil {
			logger.Debug("Kafka bridge server stopped", zap.Error(err))
		}
	}()
	return nil
}
