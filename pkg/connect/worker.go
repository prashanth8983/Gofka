package connect

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/prashanth8983/gofka/pkg/client"
)

// OffsetsTopic stores source connector positions, one record per update,
// keyed (inside the value frame) by connector name. Replay with
// last-write-wins recovers the latest position per connector.
const OffsetsTopic = "__gofka_connect_offsets"

// workerConfig holds resolved Worker options.
type workerConfig struct {
	timeout      time.Duration
	acks         int
	pollInterval time.Duration
}

// WorkerOption customizes a Worker.
type WorkerOption func(*workerConfig)

// WithTimeout sets the client request timeout.
func WithTimeout(d time.Duration) WorkerOption {
	return func(c *workerConfig) {
		if d > 0 {
			c.timeout = d
		}
	}
}

// WithAcks sets the producer acks level for source publishes and position
// writes (0, 1 or -1).
func WithAcks(acks int) WorkerOption {
	return func(c *workerConfig) { c.acks = acks }
}

// WithPollInterval sets how long sink tasks sleep when their topics have no
// new records.
func WithPollInterval(d time.Duration) WorkerOption {
	return func(c *workerConfig) {
		if d > 0 {
			c.pollInterval = d
		}
	}
}

// Worker hosts registered source and sink connectors against one broker.
type Worker struct {
	addr string
	cfg  workerConfig

	sources []*sourceTask
	sinks   []*sinkTask

	adminCC  *client.ClusterClient
	prodCC   *client.ClusterClient
	producer *client.Producer

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu      sync.Mutex
	started bool
	closed  bool
}

type sourceTask struct {
	conn     SourceConnector
	interval time.Duration
	// lastPos is the last position safely stored in OffsetsTopic; the
	// connector is rewound here when a produce batch fails part-way.
	lastPos []byte
}

type sinkTask struct {
	conn   SinkConnector
	topics []string
	group  string
	// consumers[i] consumes topics[i].
	consumers []*client.Consumer
	ccs       []*client.ClusterClient
}

// NewWorker creates a connector worker targeting the given broker address.
func NewWorker(brokerAddr string, opts ...WorkerOption) *Worker {
	cfg := workerConfig{
		timeout:      10 * time.Second,
		acks:         1,
		pollInterval: 100 * time.Millisecond,
	}
	for _, o := range opts {
		o(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Worker{addr: brokerAddr, cfg: cfg, ctx: ctx, cancel: cancel}
}

// RegisterSource adds a source connector polled every interval. Must be
// called before Start.
func (w *Worker) RegisterSource(c SourceConnector, interval time.Duration) {
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	w.sources = append(w.sources, &sourceTask{conn: c, interval: interval})
}

// RegisterSink adds a sink connector consuming the given topics in the
// given consumer group. Must be called before Start.
//
// Note: a Gofka consumer subscribes to exactly one topic, and the
// coordinator does not honor per-member subscriptions within a group, so
// when more than one topic is given each topic consumes in a derived group
// "<groupID>-<topic>" (deterministic, so restarts still resume correctly).
func (w *Worker) RegisterSink(c SinkConnector, topics []string, groupID string) {
	w.sinks = append(w.sinks, &sinkTask{conn: c, topics: append([]string(nil), topics...), group: groupID})
}

// Start restores source positions, joins sink consumer groups and launches
// the connector loops.
func (w *Worker) Start() error {
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return errors.New("connect: worker already started")
	}
	w.started = true
	w.mu.Unlock()

	w.adminCC = client.NewClusterClient(w.addr, w.cfg.timeout)
	w.prodCC = client.NewClusterClient(w.addr, w.cfg.timeout)
	w.producer = client.NewProducer(w.prodCC, &client.ProducerConfig{
		Acks:    w.cfg.acks,
		Timeout: w.cfg.timeout,
		Retries: 3,
	})

	fail := func(err error) error {
		w.teardownClients()
		return err
	}

	if err := ensureTopic(w.adminCC, OffsetsTopic); err != nil {
		return fail(fmt.Errorf("connect: ensure offsets topic: %w", err))
	}

	positions, err := w.loadPositions()
	if err != nil {
		return fail(fmt.Errorf("connect: load positions: %w", err))
	}
	for _, st := range w.sources {
		if pos, ok := positions[st.conn.Name()]; ok {
			if err := st.conn.Restore(pos); err != nil {
				return fail(fmt.Errorf("connect: restore source %q: %w", st.conn.Name(), err))
			}
			st.lastPos = pos
		} else {
			st.lastPos = st.conn.Position()
		}
	}

	for _, sk := range w.sinks {
		for _, topic := range sk.topics {
			if err := ensureTopic(w.adminCC, topic); err != nil {
				return fail(fmt.Errorf("connect: ensure sink topic %q: %w", topic, err))
			}
			group := sk.group
			if len(sk.topics) > 1 {
				group = sk.group + "-" + topic
			}
			cc := client.NewClusterClient(w.addr, w.cfg.timeout)
			cons := client.NewConsumer(cc, &client.ConsumerConfig{
				GroupID:     group,
				Topic:       topic,
				AutoCommit:  false, // committed only after Put+Flush succeed
				Timeout:     w.cfg.timeout,
				BatchSize:   500,
				PollTimeout: w.cfg.pollInterval,
			})
			if err := cons.Subscribe(topic); err != nil {
				cons.Close()
				cc.Close()
				return fail(fmt.Errorf("connect: subscribe %q (group %q): %w", topic, group, err))
			}
			sk.consumers = append(sk.consumers, cons)
			sk.ccs = append(sk.ccs, cc)
		}
	}

	for _, st := range w.sources {
		w.wg.Add(1)
		go w.runSource(st)
	}
	for _, sk := range w.sinks {
		w.wg.Add(1)
		go w.runSink(sk)
	}
	return nil
}

// Close stops all connector loops (each finishes its in-flight batch),
// closes the connectors and tears down clients. Idempotent.
func (w *Worker) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	started := w.started
	w.mu.Unlock()

	w.cancel()
	if !started {
		return nil
	}
	w.wg.Wait()

	var firstErr error
	for _, st := range w.sources {
		if err := st.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, sk := range w.sinks {
		if err := sk.conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	w.teardownClients()
	return firstErr
}

func (w *Worker) teardownClients() {
	for _, sk := range w.sinks {
		for _, cons := range sk.consumers {
			cons.Close()
		}
		for _, cc := range sk.ccs {
			cc.Close()
		}
		sk.consumers = nil
		sk.ccs = nil
	}
	if w.producer != nil {
		w.producer.Close()
	}
	if w.prodCC != nil {
		w.prodCC.Close()
	}
	if w.adminCC != nil {
		w.adminCC.Close()
	}
}

// runSource polls a source connector on its interval, publishes each batch
// and stores the connector's position after the whole batch produced
// successfully. On a mid-batch produce failure the connector is rewound to
// the last stored position (at-least-once).
func (w *Worker) runSource(st *sourceTask) {
	defer w.wg.Done()

	ticker := time.NewTicker(st.interval)
	defer ticker.Stop()

	for {
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
		}

		records, err := st.conn.Poll(w.ctx)
		if err != nil || len(records) == 0 {
			continue
		}

		ok := true
		for _, r := range records {
			if _, perr := w.producer.ProduceWithKey(r.Topic, r.Key, r.Value); perr != nil {
				ok = false
				break
			}
		}
		if !ok {
			// Rewind so the failed (and any unsent) records are re-polled.
			// Duplicates of already-produced records are possible: that is
			// the documented at-least-once trade-off.
			_ = st.conn.Restore(st.lastPos)
			continue
		}

		pos := st.conn.Position()
		if err := w.storePosition(st.conn.Name(), pos); err == nil {
			st.lastPos = pos
		}
		// A failed position write is retried implicitly after the next
		// batch; until then lastPos stays at the previous safe point.
	}
}

// runSink round-robins a sink's topic consumers: each fetched batch is
// Put, Flushed and only then offset-committed.
func (w *Worker) runSink(sk *sinkTask) {
	defer w.wg.Done()

	for {
		select {
		case <-w.ctx.Done():
			return
		default:
		}

		progressed := false
		for _, cons := range sk.consumers {
			records, err := cons.Consume()
			if err != nil || len(records) == 0 {
				continue
			}
			progressed = true

			batch := make([]SinkRecord, len(records))
			for i, r := range records {
				batch[i] = SinkRecord{
					Topic:     r.Topic,
					Partition: r.Partition,
					Offset:    r.Offset,
					Value:     r.Value,
				}
			}
			if err := sk.conn.Put(w.ctx, batch); err != nil {
				continue // offsets not committed; batch redelivered later
			}
			if err := sk.conn.Flush(w.ctx); err != nil {
				continue // not durable yet: do not commit
			}
			next := make(map[int32]int64)
			for _, r := range records {
				next[r.Partition] = r.Offset + 1
			}
			for p, off := range next {
				_ = cons.CommitOffset(p, off)
			}
		}

		if !progressed {
			select {
			case <-w.ctx.Done():
				return
			case <-time.After(w.cfg.pollInterval):
			}
		}
	}
}

// storePosition appends a connector's position to the offsets topic, keyed
// by connector name so replay recovers the latest position per connector.
func (w *Worker) storePosition(name string, pos []byte) error {
	_, err := w.producer.ProduceWithKey(OffsetsTopic, []byte(name), encodeKV([]byte(name), pos))
	return err
}

// loadPositions replays the offsets topic from offset 0 and returns the
// latest stored position per connector name. Gofka consumers always live in
// a consumer group, so the replay uses a unique throwaway group that never
// commits. Replay completes after several consecutive empty fetches.
func (w *Worker) loadPositions() (map[string][]byte, error) {
	group := fmt.Sprintf("connect-offsets-restore-%d", time.Now().UnixNano())
	cc := client.NewClusterClient(w.addr, w.cfg.timeout)
	defer cc.Close()
	cons := client.NewConsumer(cc, &client.ConsumerConfig{
		GroupID:     group,
		Topic:       OffsetsTopic,
		AutoCommit:  false,
		Timeout:     w.cfg.timeout,
		BatchSize:   500,
		PollTimeout: 20 * time.Millisecond,
	})
	if err := cons.Subscribe(OffsetsTopic); err != nil {
		return nil, err
	}
	defer cons.Close()

	for _, p := range cons.GetAssignedPartitions() {
		cons.SetPartitionOffset(p, 0)
	}

	positions := make(map[string][]byte)
	const settled = 3
	deadline := time.Now().Add(30 * time.Second)
	empty := 0
	for empty < settled {
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("timed out replaying %q", OffsetsTopic)
		}
		records, err := cons.Consume()
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if len(records) == 0 {
			empty++
			time.Sleep(30 * time.Millisecond)
			continue
		}
		empty = 0
		for _, rec := range records {
			if k, v, ok := decodeKV(rec.Value); ok {
				positions[string(k)] = append([]byte(nil), v...)
			}
		}
	}
	return positions, nil
}

// ensureTopic creates a topic with one partition if absent (idempotent on
// the broker side).
func ensureTopic(cc *client.ClusterClient, topic string) error {
	resp, err := cc.CreateTopic(topic, 1, 1)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "exist") {
			return nil
		}
		return err
	}
	if resp != nil && !resp.Success && !strings.Contains(strings.ToLower(resp.Message), "exist") {
		return fmt.Errorf("create topic %q: %s", topic, resp.Message)
	}
	return nil
}
