package kafkabridge_test

import (
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/prashanth8983/gofka/pkg/broker"
	"github.com/prashanth8983/gofka/pkg/kafkabridge"
	gofkalog "github.com/prashanth8983/gofka/pkg/log"
)

// newTestBroker mirrors the helper in pkg/broker/replication_test.go: a
// standalone broker that has won Raft leadership so the produce path works.
// Ports 10100+ keep clear of the broker package's own tests.
func newTestBroker(t *testing.T, name string, port int) *broker.Broker {
	t.Helper()
	addr := ":" + strconv.Itoa(port)
	logDir := "/tmp/gofka/kafkabridge-test-logs-" + strconv.Itoa(port)
	raftAddr := "127.0.0.1:" + strconv.Itoa(port+10000)
	raftDir := "/tmp/gofka/kafkabridge-test-raft-" + strconv.Itoa(port)
	os.RemoveAll(logDir)
	os.RemoveAll(raftDir)
	t.Cleanup(func() {
		os.RemoveAll(logDir)
		os.RemoveAll(raftDir)
	})

	b, err := broker.NewBroker(name, addr, logDir, raftAddr, raftDir)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	if err := b.Start(true, []string{raftAddr}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { b.Stop() })

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if b.Consensus().IsLeader() {
			return b
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("broker did not become Raft leader")
	return nil
}

// brokerBackend adapts a real *broker.Broker to the bridge Backend using
// only exported broker APIs. Reads go through GetLog + ReadBatch +
// DecodeRecord so per-record keys and offsets survive (ConsumeBatch only
// returns values). Writes use ProduceRecord with acks=1; the single-replica
// high watermark advances synchronously on append.
type brokerBackend struct {
	b    *broker.Broker
	port int32
}

func (a *brokerBackend) BrokerInfo() (int32, string, int32) { return 1, "127.0.0.1", a.port }

func (a *brokerBackend) Topics() []kafkabridge.TopicInfo {
	var out []kafkabridge.TopicInfo
	for _, name := range a.b.GetTopics() {
		n := int32(len(a.b.GetPartitions(name)))
		if n == 0 {
			n = 1
		}
		out = append(out, kafkabridge.TopicInfo{Name: name, Partitions: n, LeaderID: 1})
	}
	return out
}

func (a *brokerBackend) EnsureTopic(name string) error {
	return a.b.CreateTopic(name, 1) // idempotent in the broker
}

func (a *brokerBackend) Produce(topic string, partition int32, key, value []byte) (int64, error) {
	return a.b.ProduceRecord(topic, partition, key, value, 1, 5000, "", 0)
}

func (a *brokerBackend) Fetch(topic string, partition int32, offset int64, maxBytes int32) ([]kafkabridge.Record, int64, error) {
	hw := a.b.GetReplicationManager().GetHighWatermark(topic, partition)
	lg := a.b.GetLog(topic, partition)
	if lg == nil {
		return nil, hw, nil // topic known but nothing written yet
	}
	if offset >= hw {
		if offset > hw {
			return nil, hw, kafkabridge.ErrOffsetOutOfRange
		}
		return nil, hw, nil
	}
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	envelopes, _, err := lg.ReadBatch(offset, int64(maxBytes))
	if err != nil {
		return nil, hw, err
	}
	var out []kafkabridge.Record
	for _, env := range envelopes {
		recOffset, key, value, derr := gofkalog.DecodeRecord(env)
		if derr != nil {
			return nil, hw, derr
		}
		if recOffset >= hw {
			break
		}
		out = append(out, kafkabridge.Record{Offset: recOffset, Key: key, Value: value})
	}
	return out, hw, nil
}

func (a *brokerBackend) EarliestOffset(topic string, partition int32) (int64, error) {
	lg := a.b.GetLog(topic, partition)
	if lg == nil {
		return 0, nil
	}
	return lg.GetBaseOffset(), nil
}

func (a *brokerBackend) LatestOffset(topic string, partition int32) (int64, error) {
	return a.b.GetReplicationManager().GetHighWatermark(topic, partition), nil
}

func TestKgoRealBrokerRoundTrip(t *testing.T) {
	if testing.Short() {
		t.Skip("real broker e2e is slow")
	}
	b := newTestBroker(t, "kafkabridge-broker", 10100)

	const topic = "kafka-bridge-topic"
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	backend := &brokerBackend{b: b}
	addr := startBridge(t, backend, func(p int32) { backend.port = p })

	cl := kgoClient(t, addr, topic, kgo.ProducerBatchCompression(kgo.NoCompression()))
	expected := produceRecords(t, cl, topic, 50)
	consumeAndVerify(t, cl, topic, expected)
	verifyListOffsets(t, cl, topic, 0, 50)
}

func TestKgoRealBrokerGzip(t *testing.T) {
	if testing.Short() {
		t.Skip("real broker e2e is slow")
	}
	b := newTestBroker(t, "kafkabridge-broker-gzip", 10101)

	const topic = "kafka-bridge-gzip"
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	backend := &brokerBackend{b: b}
	addr := startBridge(t, backend, func(p int32) { backend.port = p })

	cl := kgoClient(t, addr, topic, kgo.ProducerBatchCompression(kgo.GzipCompression()))
	expected := produceRecords(t, cl, topic, 20)
	consumeAndVerify(t, cl, topic, expected)
	verifyListOffsets(t, cl, topic, 0, 20)
}
