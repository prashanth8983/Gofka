package streams

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/prashanth8983/gofka/pkg/client"
)

// App is a runnable instance of a topology. Obtain one with Builder.Build,
// run it with Start, and shut it down with Close.
type App struct {
	addr     string
	cfg      config
	sources  []*Stream
	tables   []*Table
	buildErr error

	adminCC  *client.ClusterClient
	prodCC   *client.ClusterClient
	producer *client.Producer
	tasks    []*sourceTask

	quit     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup

	mu      sync.Mutex
	started bool
	closed  bool
	runErr  error
}

// sourceTask is the per-source-topic runtime: one consumer in the app's
// consumer group, driven by a single goroutine (per-partition order).
type sourceTask struct {
	src   *Stream
	group string
	cc    *client.ClusterClient
	cons  *client.Consumer
}

func newApp(b *Builder) *App {
	a := &App{
		addr:    b.brokerAddr,
		cfg:     b.cfg,
		sources: b.sources,
		tables:  b.tables,
		quit:    make(chan struct{}),
	}
	if len(b.errs) > 0 {
		a.buildErr = errors.Join(b.errs...)
	}
	return a
}

// groupFor returns the consumer group used for a source topic. With a
// single source it is exactly the configured group ("streams-<appID>" by
// default). With multiple sources each topic gets its own derived group
// ("<group>-<topic>") because Gofka's coordinator assigns the flattened
// union of all subscribed topics' partitions to group members regardless of
// each member's subscription — mixed-subscription groups would misroute
// partitions.
func (a *App) groupFor(topic string) string {
	base := a.cfg.group
	if base == "" {
		base = "streams-" + a.cfg.appID
	}
	if len(a.sources) > 1 {
		return base + "-" + topic
	}
	return base
}

// Start validates the topology, restores table state from changelogs, joins
// the consumer group(s) and launches one processing goroutine per source
// topic. It returns once the app is running (or with the startup error).
func (a *App) Start() error {
	a.mu.Lock()
	if a.started {
		a.mu.Unlock()
		return errors.New("streams: app already started")
	}
	a.started = true
	a.mu.Unlock()

	if a.buildErr != nil {
		return a.buildErr
	}
	if len(a.sources) == 0 {
		return errors.New("streams: topology has no sources")
	}

	a.adminCC = client.NewClusterClient(a.addr, a.cfg.timeout)
	a.prodCC = client.NewClusterClient(a.addr, a.cfg.timeout)
	a.producer = client.NewProducer(a.prodCC, &client.ProducerConfig{
		Acks:    a.cfg.acks,
		Timeout: a.cfg.timeout,
		Retries: 3,
	})

	fail := func(err error) error {
		a.teardown()
		return err
	}

	// Source and changelog topics must exist before consumers join their
	// groups: the coordinator assigns partitions from current metadata and
	// would hand out an empty assignment for an absent topic.
	for _, s := range a.sources {
		if err := ensureTopic(a.adminCC, s.sourceTopic); err != nil {
			return fail(fmt.Errorf("streams: ensure source topic %q: %w", s.sourceTopic, err))
		}
	}
	for _, t := range a.tables {
		if err := ensureTopic(a.adminCC, t.topic); err != nil {
			return fail(fmt.Errorf("streams: ensure changelog topic %q: %w", t.topic, err))
		}
		if err := a.restoreTable(t); err != nil {
			return fail(fmt.Errorf("streams: restore table from %q: %w", t.topic, err))
		}
	}

	for _, s := range a.sources {
		group := a.groupFor(s.sourceTopic)
		cc := client.NewClusterClient(a.addr, a.cfg.timeout)
		cons := client.NewConsumer(cc, &client.ConsumerConfig{
			GroupID:     group,
			Topic:       s.sourceTopic,
			AutoCommit:  false, // offsets are committed only after processing
			Timeout:     a.cfg.timeout,
			BatchSize:   500,
			PollTimeout: a.cfg.pollInterval,
		})
		if err := cons.Subscribe(s.sourceTopic); err != nil {
			cons.Close()
			cc.Close()
			return fail(fmt.Errorf("streams: subscribe %q (group %q): %w", s.sourceTopic, group, err))
		}
		a.tasks = append(a.tasks, &sourceTask{src: s, group: group, cc: cc, cons: cons})
	}

	for _, t := range a.tasks {
		a.wg.Add(1)
		go a.runLoop(t)
	}
	return nil
}

// Err returns the error that stopped the app (an ErrorHandler Stop
// decision), or nil while it is running or after a clean Close.
func (a *App) Err() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.runErr
}

func (a *App) setErr(err error) {
	a.mu.Lock()
	if a.runErr == nil {
		a.runErr = err
	}
	a.mu.Unlock()
}

// signalStop asks every task to finish its in-flight batch and exit.
func (a *App) signalStop() {
	a.stopOnce.Do(func() { close(a.quit) })
}

// Close gracefully stops the app: every task drains its in-flight batch,
// commits the offsets of fully-processed records, then all clients are
// closed. Close is idempotent.
func (a *App) Close() {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	a.closed = true
	started := a.started
	a.mu.Unlock()

	if !started {
		return
	}
	a.signalStop()
	a.wg.Wait()
	a.teardown()
}

func (a *App) teardown() {
	for _, t := range a.tasks {
		if t.cons != nil {
			t.cons.Close()
		}
		if t.cc != nil {
			t.cc.Close()
		}
	}
	if a.producer != nil {
		a.producer.Close()
	}
	if a.prodCC != nil {
		a.prodCC.Close()
	}
	if a.adminCC != nil {
		a.adminCC.Close()
	}
}

// runLoop consumes one source topic and pushes every record through the
// topology. Offsets are tracked per partition in `processed` (next offset
// to read) and committed only after a record's full downstream processing
// succeeded — at-least-once.
func (a *App) runLoop(t *sourceTask) {
	defer a.wg.Done()

	processed := make(map[int32]int64)
	commit := func() {
		for p, off := range processed {
			_ = t.cons.CommitOffset(p, off)
		}
	}
	defer commit()

	for {
		select {
		case <-a.quit:
			return
		default:
		}

		records, err := t.cons.Consume()
		if err != nil {
			// Transient fetch error (leadership move, reconnect): back off.
			if !a.sleep(a.cfg.pollInterval) {
				return
			}
			continue
		}
		if len(records) == 0 {
			if !a.sleep(a.cfg.pollInterval) {
				return
			}
			continue
		}

		// Drain the whole fetched batch even if Close is signaled mid-batch:
		// these records are in flight and must be finished (or handed to the
		// error handler) before their offsets can be committed.
		for _, cr := range records {
			r := Record{
				Topic:     cr.Topic,
				Partition: cr.Partition,
				Offset:    cr.Offset,
				Value:     cr.Value,
			}
			if perr := a.process(t.src, r); perr != nil {
				if a.cfg.onError(r, perr) == Stop {
					// Commit everything fully processed BEFORE the failing
					// record, then stop the app. The failing record's offset
					// is not committed: a restart resumes exactly there.
					commit()
					a.setErr(fmt.Errorf("streams: processing %s[%d]@%d: %w",
						r.Topic, r.Partition, r.Offset, perr))
					a.signalStop()
					return
				}
				// Continue: skip the record; its offset is committed below.
			}
			processed[cr.Partition] = cr.Offset + 1
		}
		commit()
	}
}

// sleep waits for d or until the app is asked to stop; it reports whether
// the caller should keep running.
func (a *App) sleep(d time.Duration) bool {
	select {
	case <-a.quit:
		return false
	case <-time.After(d):
		return true
	}
}

// process pushes a record through node n and its descendants.
func (a *App) process(n *Stream, r Record) error {
	switch n.kind {
	case kindFilter:
		if !n.pred(r) {
			return nil
		}
	case kindMap:
		nr, err := n.mapper(r)
		if err != nil {
			return err
		}
		r = nr
	case kindSelectKey:
		r.Key = n.keyFn(r)
	case kindBranch:
		// Route to the FIRST branch whose predicate matches; drop otherwise.
		for _, c := range n.children {
			if c.pred(r) {
				return a.processChildren(c, r)
			}
		}
		return nil
	case kindTo:
		return a.produceSink(n.sinkTopic, r)
	case kindForEach:
		return n.foreachFn(r)
	case kindAggregate:
		return a.applyAggregate(n.table, r)
	}
	return a.processChildren(n, r)
}

func (a *App) processChildren(n *Stream, r Record) error {
	for _, c := range n.children {
		if err := a.process(c, r); err != nil {
			return err
		}
	}
	return nil
}

// produceSink writes a record's value to a sink topic, keyed when the
// pipeline set a key (consistent partition routing).
func (a *App) produceSink(topic string, r Record) error {
	var err error
	if len(r.Key) > 0 {
		_, err = a.producer.ProduceWithKey(topic, r.Key, r.Value)
	} else {
		_, err = a.producer.Produce(topic, r.Value)
	}
	return err
}

// applyAggregate folds a record into its table. The new state is written to
// the changelog FIRST; only when that produce succeeds is the in-memory map
// updated (and, later, the source offset committed). A failure surfaces to
// the error handler with memory and changelog still consistent.
func (a *App) applyAggregate(t *Table, r Record) error {
	if len(r.Key) == 0 {
		return fmt.Errorf("streams: aggregate record from %s[%d]@%d has no key (missing SelectKey?)",
			r.Topic, r.Partition, r.Offset)
	}
	next := t.agg(t.current(r.Key), r)
	if _, err := a.producer.ProduceWithKey(t.topic, r.Key, encodeKV(r.Key, next)); err != nil {
		return fmt.Errorf("streams: changelog produce to %q: %w", t.topic, err)
	}
	t.put(r.Key, next)
	return nil
}

// restoreTable rebuilds a table's in-memory state by replaying its
// changelog topic from offset 0 before the app starts processing. Gofka
// consumers always operate inside a consumer group, so the replay uses a
// throwaway group (unique per restore, never committed) — the closest
// equivalent of Kafka Streams' group-less restore consumer. Replay is
// considered complete after several consecutive empty fetches.
func (a *App) restoreTable(t *Table) error {
	group := fmt.Sprintf("%s-restore-%s-%d", a.groupFor(t.topic), t.topic, time.Now().UnixNano())
	cc := client.NewClusterClient(a.addr, a.cfg.timeout)
	defer cc.Close()
	cons := client.NewConsumer(cc, &client.ConsumerConfig{
		GroupID:     group,
		Topic:       t.topic,
		AutoCommit:  false,
		Timeout:     a.cfg.timeout,
		BatchSize:   500,
		PollTimeout: 20 * time.Millisecond,
	})
	if err := cons.Subscribe(t.topic); err != nil {
		return err
	}
	defer cons.Close()

	for _, p := range cons.GetAssignedPartitions() {
		cons.SetPartitionOffset(p, 0)
	}

	const settled = 3 // consecutive empty fetches that mean "caught up"
	deadline := time.Now().Add(30 * time.Second)
	empty := 0
	for empty < settled {
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out replaying changelog %q", t.topic)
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
				t.restorePut(k, v) // last write per key wins
			}
		}
	}
	return nil
}

// ensureTopic creates a topic with one partition if it does not exist.
// Creation is idempotent on the broker; "already exists" style responses
// are treated as success.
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
