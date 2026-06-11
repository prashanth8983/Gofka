package broker

import (
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"strconv"

	"github.com/prashanth8983/gofka/pkg/kafkabridge"
	logpkg "github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/metadata"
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

// ---------------------------------------------------------------------------
// BatchBackend: Kafka-wire batch passthrough (zero re-encode).
//
// Produce: the raw v2 record batch (CRC already validated by the bridge) is
// stored verbatim as ONE batch envelope spanning RecordCount offsets; the
// base offset is stamped into the wire bytes inside the log lock, exploiting
// that Kafka's batch CRC excludes the baseOffset field. Fetch: stored wire
// batches are returned as byte ranges; runs of non-Kafka records (native
// producers, mixed topics) are synthesized into a batch on the fly.
// ---------------------------------------------------------------------------

func (a *kafkaBackend) ProduceRawBatch(topic string, partition int32, rb kafkabridge.RawBatch) (int64, error) {
	p, ok := a.b.metadataStore.GetPartition(topic, partition)
	if !ok {
		return 0, kafkabridge.ErrUnknownTopicOrPartition
	}
	if p.Leader != a.b.nodeID {
		return 0, fmt.Errorf("not leader for %s-%d", topic, partition)
	}
	if t, ok := a.b.metadataStore.GetTopic(topic); ok &&
		t.ConfigString(metadata.ConfigCleanupPolicy, metadata.CleanupPolicyDelete) == metadata.CleanupPolicyCompact {
		// Compaction is per-record; wire batches are opaque to it.
		return 0, fmt.Errorf("batch produce is not supported on compacted topic %s", topic)
	}

	plog, err := a.b.getOrCreateLogForPartition(topic, partition)
	if err != nil {
		return 0, err
	}

	base, err := plog.AppendBatchWith(rb.RecordCount, logpkg.AttrsWithKafkaWire(0), rb.Bytes, func(base int64) {
		kafkabridge.PatchBaseOffset(rb.Bytes, base)
	})
	if err != nil {
		return 0, err
	}
	a.b.replicationManager.OnLeaderAppend(topic, partition)
	return base, nil
}

func (a *kafkaBackend) FetchRawBatches(topic string, partition int32, offset int64, maxBytes int32) ([][]byte, int64, error) {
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

	envelopes, _, err := plog.ReadEnvelopesFrom(offset, int64(maxBytes))
	if err != nil {
		if errors.Is(err, logpkg.ErrOffsetCompacted) {
			return nil, hw, nil
		}
		return nil, hw, err
	}

	var batches [][]byte
	var total int64
	// Plain records between wire batches accumulate here and are
	// synthesized into one batch per run.
	var run []kafkabridge.Record
	flushRun := func() {
		if len(run) > 0 {
			b := kafkabridge.EncodeBatch(run)
			batches = append(batches, b)
			total += int64(len(b))
			run = nil
		}
	}

	for _, env := range envelopes {
		if env.BaseOffset >= hw {
			break
		}
		if len(batches) > 0 && total >= int64(maxBytes) {
			break
		}
		if logpkg.IsBatch(env.Attrs) && logpkg.IsKafkaWire(env.Attrs) {
			// A wire batch is served whole; never expose one that the ISR
			// has not fully committed.
			if env.BaseOffset+int64(env.Count) > hw {
				break
			}
			flushRun()
			batches = append(batches, env.Value)
			total += int64(len(env.Value))
			continue
		}
		if logpkg.IsControl(env.Attrs) {
			continue // transaction markers are internal
		}
		value, derr := decompressValue(env.Value, env.Attrs)
		if derr != nil {
			return batches, hw, derr
		}
		run = append(run, kafkabridge.Record{Offset: env.BaseOffset, Key: env.Key, Value: value})
	}
	flushRun()
	return batches, hw, nil
}

// logicalRecord is one consumable record after batch-envelope explosion.
type logicalRecord struct {
	offset int64
	attrs  byte
	value  []byte
}

// explodeEnvelopes flattens plain and batch envelopes into logical records.
// Kafka-wire batch payloads are decoded (and decompressed) by the bridge
// codec; plain records keep their attrs so callers decompress via
// decompressValue.
func explodeEnvelopes(envelopes []logpkg.Envelope) ([]logicalRecord, error) {
	out := make([]logicalRecord, 0, len(envelopes))
	for _, env := range envelopes {
		if logpkg.IsBatch(env.Attrs) {
			if !logpkg.IsKafkaWire(env.Attrs) {
				return nil, fmt.Errorf("unsupported batch payload format (attrs 0x%02x)", env.Attrs)
			}
			recs, err := kafkabridge.DecodeBatchRecords(env.Value)
			if err != nil {
				return nil, fmt.Errorf("corrupt kafka batch at offset %d: %w", env.BaseOffset, err)
			}
			for _, r := range recs {
				out = append(out, logicalRecord{offset: r.Offset, value: r.Value})
			}
			continue
		}
		out = append(out, logicalRecord{offset: env.BaseOffset, attrs: env.Attrs, value: env.Value})
	}
	return out, nil
}
