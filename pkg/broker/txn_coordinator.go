package broker

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	logpkg "github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// Transaction coordination.
//
// Every transactional id is owned by exactly one broker — its transaction
// coordinator — chosen exactly like consumer-group coordinators: the leader
// of partition metadata.CoordinatorPartition(txnID, n) of the internal
// compacted topic metadata.TxnTopicName ("__gofka_txn"). Transaction state is
// persisted as keyed records in that partition (key = transactional id,
// acks=all), so it survives broker failover: a new coordinator replays the
// partition to rebuild its cache, exactly like the offset manager.
//
// State machine per transactional id:
//
//	(none) --InitProducerId--> complete (epoch e)
//	complete --AddPartitionsToTxn/TxnOffsetCommit--> ongoing
//	ongoing  --AddPartitionsToTxn/TxnOffsetCommit--> ongoing
//	ongoing  --EndTxn(commit)--> prepare_commit --markers+offsets--> complete
//	ongoing  --EndTxn(abort)---> prepare_abort  --markers----------> complete
//	ongoing  --timeout (janitor)--> prepare_abort --markers--------> complete
//	prepare_* --marker write fails--> stays prepare_* (janitor retries)
//	any in-flight state --InitProducerId--> aborted, then complete at epoch e+1
//
// SIMPLIFICATIONS vs Kafka (each documented at its site too):
//   - producer id == transactional id (stable across epochs); Kafka allocates
//     numeric pids from a counter.
//   - InitProducerId aborts an in-flight transaction even in prepare_commit
//     (Kafka finishes the commit first).
//   - The data path trusts the client to call AddPartitionsToTxn before
//     producing to a partition; the partition leader does not verify
//     membership with the coordinator.
//   - The txn topic is provisioned lazily on first transactional use (plus a
//     controller background loop), without the offsets topic's
//     cluster-forming stabilization delay.

// Transaction states stored in __gofka_txn.
const (
	txnStateOngoing       = "ongoing"
	txnStatePrepareCommit = "prepare_commit"
	txnStatePrepareAbort  = "prepare_abort"
	txnStateComplete      = "complete"
)

// defaultTxnTimeoutMs bounds how long a transaction may stay ongoing without
// an EndTxn before the janitor aborts it.
const defaultTxnTimeoutMs int32 = 60000

// TxnPartition identifies one partition registered in a transaction.
type TxnPartition struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
}

// TxnStagedOffset is a consumer-offset commit staged inside a transaction;
// it is applied through the offset manager only if the transaction commits.
type TxnStagedOffset struct {
	Group     string `json:"group"`
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
}

// txnState is the per-transactional-id record persisted in __gofka_txn.
type txnState struct {
	ProducerID    string            `json:"producer_id"`
	Epoch         int32             `json:"epoch"`
	State         string            `json:"state"`
	Partitions    []TxnPartition    `json:"partitions,omitempty"`
	StagedOffsets []TxnStagedOffset `json:"staged_offsets,omitempty"`
	TimeoutMs     int32             `json:"timeout_ms"`
	LastUpdate    time.Time         `json:"last_update"`
}

func (s *txnState) inFlight() bool {
	return s.State == txnStateOngoing || s.State == txnStatePrepareCommit || s.State == txnStatePrepareAbort
}

func (s *txnState) clone() *txnState {
	c := *s
	c.Partitions = append([]TxnPartition(nil), s.Partitions...)
	c.StagedOffsets = append([]TxnStagedOffset(nil), s.StagedOffsets...)
	return &c
}

// txnCoordinator owns the transactional-id state machine for the txn-topic
// partitions this broker leads. One coarse mutex serializes all local
// coordinator operations; this keeps read-modify-write cycles (validate ->
// mutate -> persist) atomic at the cost of throughput, which is acceptable
// for this scoped implementation.
type txnCoordinator struct {
	mu     sync.Mutex
	broker *Broker

	// txns caches transactional-id state for loaded txn-topic partitions;
	// __gofka_txn is the source of truth.
	txns map[string]*txnState

	// loadedPartitions tracks which txn-topic partitions have been replayed
	// into the cache while this broker led them (same pattern as the offset
	// manager: invalidated on leadership loss, replayed on re-promotion).
	loadedPartitions map[int32]bool
}

func newTxnCoordinator(b *Broker) *txnCoordinator {
	return &txnCoordinator{
		broker:           b,
		txns:             make(map[string]*txnState),
		loadedPartitions: make(map[int32]bool),
	}
}

// ---------------------------------------------------------------------------
// Routing (mirrors the consumer-group coordinator path)
// ---------------------------------------------------------------------------

// FindTxnCoordinator resolves the coordinator broker for a transactional id:
// the leader of the id's __gofka_txn partition.
func (b *Broker) FindTxnCoordinator(txnID string) (coordinatorID string, coordinatorAddr string, err error) {
	topic, ok := b.metadataStore.GetTopic(metadata.TxnTopicName)
	if !ok {
		// Txn topic not provisioned yet — standalone fallback.
		return b.nodeID, b.addr, nil
	}
	p := metadata.CoordinatorPartition(txnID, topic.NumPartitions)
	partition, ok := b.metadataStore.GetPartition(metadata.TxnTopicName, p)
	if !ok || partition.Leader == "" {
		return "", "", fmt.Errorf("no leader known for txn partition %s-%d (transactional id %s)",
			metadata.TxnTopicName, p, txnID)
	}
	broker, ok := b.metadataStore.GetBroker(partition.Leader)
	if !ok {
		return "", "", fmt.Errorf("txn coordinator broker %s for %s not found in metadata", partition.Leader, txnID)
	}
	return broker.ID, broker.Addr, nil
}

// isTxnCoordinatorFor reports whether this broker coordinates the
// transactional id.
func (b *Broker) isTxnCoordinatorFor(txnID string) bool {
	id, _, err := b.FindTxnCoordinator(txnID)
	return err == nil && id == b.nodeID
}

// txnCoordinatorRoute decides whether a txn request is handled locally
// (proxy=false) or forwarded to grpcAddr, the coordinator's gRPC address.
func (b *Broker) txnCoordinatorRoute(txnID string) (proxy bool, grpcAddr string, err error) {
	if _, ok := b.metadataStore.GetTopic(metadata.TxnTopicName); !ok {
		return false, "", nil
	}
	id, addr, err := b.FindTxnCoordinator(txnID)
	if err != nil {
		return false, "", err
	}
	if id == b.nodeID {
		return false, "", nil
	}
	grpcAddr = grpcAddrForBroker(addr)
	if grpcAddr == "" {
		return false, "", fmt.Errorf("cannot derive gRPC address for txn coordinator %s (%s)", id, addr)
	}
	return true, grpcAddr, nil
}

// ---------------------------------------------------------------------------
// Broker-side public API (routes to the coordinator; these four methods plus
// ProduceTxnRecord are what clients build on)
// ---------------------------------------------------------------------------

// InitProducerID starts (or resumes) a producer session. An empty
// transactional id returns a fresh synthetic producer id with epoch 0 and no
// durable state (idempotence-only). A non-empty transactional id returns a
// stable producer id (the transactional id itself) with a bumped epoch that
// fences every earlier session; any transaction left in flight by the
// previous epoch is aborted first.
func (b *Broker) InitProducerID(transactionalID string, timeoutMs int32) (producerID string, epoch int32, err error) {
	if transactionalID == "" {
		return randomProducerID(), 0, nil
	}
	if err := b.txnCoordinator.ensureTxnTopic(); err != nil {
		return "", 0, err
	}
	proxy, addr, err := b.txnCoordinatorRoute(transactionalID)
	if err != nil {
		return "", 0, err
	}
	if proxy {
		return b.replicationManager.brokerClient.InitProducerIdOnBroker(addr, transactionalID, timeoutMs)
	}
	return b.txnCoordinator.initProducerIDLocal(transactionalID, timeoutMs)
}

// AddPartitionsToTxn registers partitions the transaction will produce to,
// so EndTxn knows where to write markers. Must be called before producing to
// the partitions (trusted, not enforced — see package comment).
func (b *Broker) AddPartitionsToTxn(transactionalID, producerID string, producerEpoch int32, topic string, partitions []int32) error {
	proxy, addr, err := b.txnCoordinatorRoute(transactionalID)
	if err != nil {
		return err
	}
	if proxy {
		return b.replicationManager.brokerClient.AddPartitionsToTxnOnBroker(addr, transactionalID, producerID, producerEpoch, topic, partitions)
	}
	return b.txnCoordinator.addPartitionsLocal(transactionalID, producerID, producerEpoch, topic, partitions)
}

// TxnOffsetCommit stages a consumer-offset commit inside the transaction; it
// becomes visible through the offset manager only if the transaction commits.
func (b *Broker) TxnOffsetCommit(transactionalID, producerID string, producerEpoch int32, groupID, topic string, partition int32, offset int64) error {
	proxy, addr, err := b.txnCoordinatorRoute(transactionalID)
	if err != nil {
		return err
	}
	if proxy {
		return b.replicationManager.brokerClient.TxnOffsetCommitOnBroker(addr, transactionalID, producerID, producerEpoch, groupID, topic, partition, offset)
	}
	return b.txnCoordinator.txnOffsetCommitLocal(transactionalID, producerID, producerEpoch, groupID, topic, partition, offset)
}

// EndTxn commits (committed=true) or aborts the transaction: the coordinator
// durably records the decision, writes commit/abort markers into every
// registered partition, applies staged offsets on commit, and completes.
func (b *Broker) EndTxn(transactionalID, producerID string, producerEpoch int32, committed bool) error {
	proxy, addr, err := b.txnCoordinatorRoute(transactionalID)
	if err != nil {
		return err
	}
	if proxy {
		return b.replicationManager.brokerClient.EndTxnOnBroker(addr, transactionalID, producerID, producerEpoch, committed)
	}
	return b.txnCoordinator.endTxnLocal(transactionalID, producerID, producerEpoch, committed)
}

// randomProducerID generates a synthetic producer id for idempotence-only
// sessions (empty transactional id).
func randomProducerID() string {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("pid-%d", time.Now().UnixNano())
	}
	return "pid-" + hex.EncodeToString(buf)
}

// ---------------------------------------------------------------------------
// Provisioning and cache management
// ---------------------------------------------------------------------------

// ensureTxnTopic lazily provisions __gofka_txn on first transactional use
// (the controller background loop also provisions it; see controller_loop.go,
// which additionally applies cleanup.policy=compact). Unlike the offsets
// topic there is no cluster-forming stabilization delay: an explicit
// transactional request implies the cluster is in service. RF is
// min(3, registered brokers).
func (c *txnCoordinator) ensureTxnTopic() error {
	b := c.broker
	if _, ok := b.metadataStore.GetTopic(metadata.TxnTopicName); ok {
		return nil
	}
	rf := int32(1)
	if n := len(b.metadataStore.GetBrokers()); n > 1 {
		rf = int32(min(3, n))
	}
	if err := b.CreateTopicWithReplication(metadata.TxnTopicName, metadata.DefaultTxnTopicPartitions, rf); err != nil {
		return fmt.Errorf("failed to provision txn topic: %w", err)
	}
	b.replicationManager.Reconcile()
	return nil
}

// coordinatorPartitionFor maps a transactional id to its txn-topic partition.
func (c *txnCoordinator) coordinatorPartitionFor(txnID string) (int32, error) {
	t, ok := c.broker.metadataStore.GetTopic(metadata.TxnTopicName)
	if !ok {
		return 0, fmt.Errorf("txn topic %s not provisioned", metadata.TxnTopicName)
	}
	return metadata.CoordinatorPartition(txnID, t.NumPartitions), nil
}

// invalidateUnledTxnPartitions drops loaded-state and cached transactions for
// txn-topic partitions this broker no longer leads, so a re-promoted
// coordinator replays the log instead of serving a stale cache (same
// reasoning as OffsetManager.invalidateUnledOffsetPartitions).
func (c *txnCoordinator) invalidateUnledTxnPartitions() {
	b := c.broker
	t, ok := b.metadataStore.GetTopic(metadata.TxnTopicName)
	if !ok || b.replicationManager == nil {
		return
	}

	c.mu.Lock()
	loaded := make([]int32, 0, len(c.loadedPartitions))
	for p := range c.loadedPartitions {
		loaded = append(loaded, p)
	}
	c.mu.Unlock()
	if len(loaded) == 0 {
		return
	}

	stale := make(map[int32]bool)
	for _, p := range loaded {
		if !b.replicationManager.IsLeader(metadata.TxnTopicName, p) {
			stale[p] = true
		}
	}
	if len(stale) == 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for p := range stale {
		delete(c.loadedPartitions, p)
	}
	for txnID := range c.txns {
		if stale[metadata.CoordinatorPartition(txnID, t.NumPartitions)] {
			delete(c.txns, txnID)
		}
	}
	logger.Info("Invalidated txn cache for partitions no longer led")
}

// ensureTxnPartitionLoadedLocked replays one txn-topic partition into the
// cache (later records win; an empty value is a tombstone). Caller holds c.mu.
func (c *txnCoordinator) ensureTxnPartitionLoadedLocked(p int32) error {
	if c.loadedPartitions[p] {
		return nil
	}

	plog, err := c.broker.getOrCreateLogForPartition(metadata.TxnTopicName, p)
	if err != nil {
		return fmt.Errorf("failed to open txn partition %d: %w", p, err)
	}

	base := plog.GetBaseOffset()
	leo := plog.GetLogEndOffset()
	for off := base; off < leo; {
		envelopes, next, err := plog.ReadBatch(off, 1<<20)
		if err != nil {
			return fmt.Errorf("failed to replay txn partition %d at offset %d: %w", p, off, err)
		}
		if len(envelopes) == 0 {
			if next <= off {
				break
			}
			off = next
			continue
		}
		for _, env := range envelopes {
			recOffset, key, value, derr := logpkg.DecodeRecord(env)
			if derr != nil {
				return fmt.Errorf("corrupt record in txn partition %d: %w", p, derr)
			}
			c.applyTxnRecordLocked(key, value)
			if recOffset+1 > off {
				off = recOffset + 1
			}
		}
		if next > off {
			off = next
		}
	}

	c.loadedPartitions[p] = true
	logger.Info("Replayed txn partition into cache",
		zap.Int32("partition", p),
		zap.Int64("base_offset", base),
		zap.Int64("log_end_offset", leo))
	return nil
}

// applyTxnRecordLocked applies one replayed txn-topic record to the cache.
// Caller holds c.mu.
func (c *txnCoordinator) applyTxnRecordLocked(key, value []byte) {
	txnID := string(key)
	if txnID == "" {
		return
	}
	if len(value) == 0 {
		delete(c.txns, txnID)
		return
	}
	var st txnState
	if err := json.Unmarshal(value, &st); err != nil {
		logger.Warn("Skipping undecodable txn record", zap.String("txn_id", txnID), zap.Error(err))
		return
	}
	c.txns[txnID] = &st
}

// loadForLocked replays the txn-topic partition owning txnID into the cache
// if not already loaded. Caller holds c.mu.
func (c *txnCoordinator) loadForLocked(txnID string) error {
	p, err := c.coordinatorPartitionFor(txnID)
	if err != nil {
		return err
	}
	return c.ensureTxnPartitionLoadedLocked(p)
}

// persistLocked durably writes st as the latest state for txnID (keyed
// record, acks=all) into the id's txn partition and updates the cache.
// Caller holds c.mu.
func (c *txnCoordinator) persistLocked(txnID string, st *txnState) error {
	p, err := c.coordinatorPartitionFor(txnID)
	if err != nil {
		return err
	}
	value, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("failed to marshal txn state: %w", err)
	}
	if _, err := c.broker.ProduceRecord(metadata.TxnTopicName, p, []byte(txnID), value, -1 /*acks=all*/, 5000, "", 0); err != nil {
		return fmt.Errorf("failed to replicate txn state: %w", err)
	}
	c.txns[txnID] = st.clone()
	return nil
}

// validateLocked checks (pid, epoch) against the stored state for txnID.
// Caller holds c.mu (with the partition loaded).
func (c *txnCoordinator) validateLocked(txnID, pid string, epoch int32) (*txnState, error) {
	cur, ok := c.txns[txnID]
	if !ok {
		return nil, fmt.Errorf("unknown transactional id %q (call InitProducerId first)", txnID)
	}
	if pid != "" && pid != cur.ProducerID {
		return nil, fmt.Errorf("producer id %q does not match transactional id %q (expected %q)", pid, txnID, cur.ProducerID)
	}
	if epoch < cur.Epoch {
		return nil, fmt.Errorf("fenced: producer epoch %d is older than current epoch %d for transactional id %q", epoch, cur.Epoch, txnID)
	}
	if epoch > cur.Epoch {
		return nil, fmt.Errorf("unknown producer epoch %d for transactional id %q (current %d)", epoch, txnID, cur.Epoch)
	}
	return cur.clone(), nil
}

// ---------------------------------------------------------------------------
// Local coordinator operations (this broker leads the id's txn partition)
// ---------------------------------------------------------------------------

// initProducerIDLocal implements InitProducerId on the coordinator: bump the
// epoch (0 for a brand-new id), abort any transaction the previous epoch left
// in flight, persist, and return the stable producer id.
//
// SIMPLIFICATION: producer id == transactional id, stable across epochs.
// SIMPLIFICATION: an in-flight prepare_commit is aborted, not finished
// (Kafka completes the commit before bumping the epoch).
func (c *txnCoordinator) initProducerIDLocal(txnID string, timeoutMs int32) (string, int32, error) {
	if timeoutMs <= 0 {
		timeoutMs = defaultTxnTimeoutMs
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.loadForLocked(txnID); err != nil {
		return "", 0, err
	}

	pid := txnID
	newEpoch := int32(0)
	if cur, ok := c.txns[txnID]; ok {
		pid = cur.ProducerID
		if pid == "" {
			pid = txnID
		}
		newEpoch = cur.Epoch + 1

		// Abort whatever the previous epoch left in flight before handing
		// out the new epoch.
		if cur.inFlight() {
			abort := cur.clone()
			abort.State = txnStatePrepareAbort
			abort.LastUpdate = time.Now()
			if err := c.persistLocked(txnID, abort); err != nil {
				return "", 0, err
			}
			if err := c.completeTxnLocked(txnID, abort, false); err != nil {
				return "", 0, fmt.Errorf("failed to abort in-flight transaction for %q: %w", txnID, err)
			}
		}
	}

	st := &txnState{
		ProducerID: pid,
		Epoch:      newEpoch,
		State:      txnStateComplete,
		TimeoutMs:  timeoutMs,
		LastUpdate: time.Now(),
	}
	if err := c.persistLocked(txnID, st); err != nil {
		return "", 0, err
	}

	// Make this broker's data path aware of the new epoch immediately, so a
	// zombie producing here at the old epoch is fenced even before any
	// marker arrives.
	c.broker.producerState.observeEpoch(pid, newEpoch)

	logger.Info("InitProducerId",
		zap.String("txn_id", txnID),
		zap.String("pid", pid),
		zap.Int32("epoch", newEpoch))
	return pid, newEpoch, nil
}

// addPartitionsLocal registers partitions in the (possibly newly begun)
// transaction.
func (c *txnCoordinator) addPartitionsLocal(txnID, pid string, epoch int32, topic string, partitions []int32) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.loadForLocked(txnID); err != nil {
		return err
	}

	st, err := c.validateLocked(txnID, pid, epoch)
	if err != nil {
		return err
	}
	switch st.State {
	case txnStatePrepareCommit, txnStatePrepareAbort:
		return fmt.Errorf("transaction for %q is completing (%s); retry after it finishes", txnID, st.State)
	case txnStateComplete:
		// Begin a new transaction.
		st.State = txnStateOngoing
		st.Partitions = nil
		st.StagedOffsets = nil
	}

	have := make(map[TxnPartition]bool, len(st.Partitions))
	for _, p := range st.Partitions {
		have[p] = true
	}
	for _, p := range partitions {
		tp := TxnPartition{Topic: topic, Partition: p}
		if !have[tp] {
			st.Partitions = append(st.Partitions, tp)
			have[tp] = true
		}
	}
	st.LastUpdate = time.Now()
	return c.persistLocked(txnID, st)
}

// txnOffsetCommitLocal stages a consumer-offset commit in the transaction.
func (c *txnCoordinator) txnOffsetCommitLocal(txnID, pid string, epoch int32, group, topic string, partition int32, offset int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.loadForLocked(txnID); err != nil {
		return err
	}

	st, err := c.validateLocked(txnID, pid, epoch)
	if err != nil {
		return err
	}
	switch st.State {
	case txnStatePrepareCommit, txnStatePrepareAbort:
		return fmt.Errorf("transaction for %q is completing (%s)", txnID, st.State)
	case txnStateComplete:
		st.State = txnStateOngoing
		st.Partitions = nil
		st.StagedOffsets = nil
	}

	replaced := false
	for i := range st.StagedOffsets {
		so := &st.StagedOffsets[i]
		if so.Group == group && so.Topic == topic && so.Partition == partition {
			so.Offset = offset
			replaced = true
			break
		}
	}
	if !replaced {
		st.StagedOffsets = append(st.StagedOffsets, TxnStagedOffset{
			Group: group, Topic: topic, Partition: partition, Offset: offset,
		})
	}
	st.LastUpdate = time.Now()
	return c.persistLocked(txnID, st)
}

// endTxnLocal drives the two-phase completion: persist the prepare decision,
// write markers everywhere, apply staged offsets on commit, persist complete.
func (c *txnCoordinator) endTxnLocal(txnID, pid string, epoch int32, commit bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.loadForLocked(txnID); err != nil {
		return err
	}

	st, err := c.validateLocked(txnID, pid, epoch)
	if err != nil {
		return err
	}
	switch st.State {
	case txnStateComplete:
		return fmt.Errorf("no transaction in progress for %q", txnID)
	case txnStatePrepareCommit:
		if !commit {
			return fmt.Errorf("transaction for %q is already committing", txnID)
		}
		// Retry of a stuck commit: fall through to completion.
	case txnStatePrepareAbort:
		if commit {
			return fmt.Errorf("transaction for %q is already aborting", txnID)
		}
	case txnStateOngoing:
		if commit {
			st.State = txnStatePrepareCommit
		} else {
			st.State = txnStatePrepareAbort
		}
		st.LastUpdate = time.Now()
		if err := c.persistLocked(txnID, st); err != nil {
			return err
		}
	}

	return c.completeTxnLocked(txnID, st, commit)
}

// completeTxnLocked finishes a prepared transaction: markers to every
// registered partition, staged offsets on commit, then the final compacted
// "complete" record. On marker/offset failure the state stays prepare_* and
// the janitor retries. Caller holds c.mu.
func (c *txnCoordinator) completeTxnLocked(txnID string, st *txnState, commit bool) error {
	for _, tp := range st.Partitions {
		if err := c.writeMarker(tp.Topic, tp.Partition, st.ProducerID, st.Epoch, commit); err != nil {
			return fmt.Errorf("failed to write txn marker to %s-%d: %w", tp.Topic, tp.Partition, err)
		}
	}

	if commit {
		// Staged offsets go through the offset manager's normal commit path
		// (which proxies to the group's coordinator when that is another
		// broker). Commits are idempotent, so janitor retries are safe.
		for _, so := range st.StagedOffsets {
			if err := c.broker.offsetManager.CommitOffset(so.Group, so.Topic, so.Partition, so.Offset, "txn"); err != nil {
				return fmt.Errorf("failed to apply staged offset for group %s %s-%d: %w", so.Group, so.Topic, so.Partition, err)
			}
		}
	}

	final := &txnState{
		ProducerID: st.ProducerID,
		Epoch:      st.Epoch,
		State:      txnStateComplete,
		TimeoutMs:  st.TimeoutMs,
		LastUpdate: time.Now(),
	}
	if err := c.persistLocked(txnID, final); err != nil {
		return err
	}

	logger.Info("Transaction completed",
		zap.String("txn_id", txnID),
		zap.Bool("commit", commit),
		zap.Int32("epoch", st.Epoch))
	return nil
}

// writeMarker writes one commit/abort marker: a local append when this broker
// leads the partition, otherwise a WriteTxnMarker RPC to the leader. Up to 3
// attempts; a persistent failure leaves the transaction in prepare_* for the
// janitor.
func (c *txnCoordinator) writeMarker(topic string, partition int32, pid string, epoch int32, commit bool) error {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(200 * time.Millisecond)
		}
		p, _ := c.broker.metadataStore.GetPartition(topic, partition)
		if p == nil {
			lastErr = fmt.Errorf("partition %s-%d not found", topic, partition)
			continue
		}
		if p.Leader == c.broker.nodeID {
			lastErr = c.broker.writeTxnMarkerLocal(topic, partition, pid, epoch, commit)
		} else {
			leader, ok := c.broker.metadataStore.GetBroker(p.Leader)
			if !ok {
				lastErr = fmt.Errorf("leader %s of %s-%d not in metadata", p.Leader, topic, partition)
				continue
			}
			addr := grpcAddrForBroker(leader.Addr)
			if addr == "" {
				lastErr = fmt.Errorf("cannot derive gRPC address for leader %s", p.Leader)
				continue
			}
			lastErr = c.broker.replicationManager.brokerClient.WriteTxnMarkerOnBroker(addr, topic, partition, pid, epoch, commit)
		}
		if lastErr == nil {
			return nil
		}
	}
	return lastErr
}

// ---------------------------------------------------------------------------
// Janitor
// ---------------------------------------------------------------------------

// janitorLoop periodically (1) invalidates cache for partitions no longer
// led, (2) replays led txn partitions so recovered/ inherited state is
// visible, (3) aborts ongoing transactions past their timeout, and (4)
// retries completion of stuck prepare_* transactions.
func (b *Broker) txnJanitorLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			b.txnCoordinator.janitorPass()
		}
	}
}

func (c *txnCoordinator) janitorPass() {
	b := c.broker
	t, ok := b.metadataStore.GetTopic(metadata.TxnTopicName)
	if !ok {
		return
	}

	c.invalidateUnledTxnPartitions()

	c.mu.Lock()
	defer c.mu.Unlock()

	// Replay every led txn partition (cheap once loaded) so transactions
	// recovered from disk or inherited via failover are in the cache.
	for p := int32(0); p < t.NumPartitions; p++ {
		if !b.replicationManager.IsLeader(metadata.TxnTopicName, p) {
			continue
		}
		if err := c.ensureTxnPartitionLoadedLocked(p); err != nil {
			logger.Warn("Janitor failed to load txn partition", zap.Int32("partition", p), zap.Error(err))
		}
	}

	now := time.Now()
	for txnID, cached := range c.txns {
		if !b.isTxnCoordinatorFor(txnID) {
			continue
		}
		st := cached.clone()
		switch st.State {
		case txnStateOngoing:
			timeout := time.Duration(st.TimeoutMs) * time.Millisecond
			if timeout <= 0 {
				timeout = time.Duration(defaultTxnTimeoutMs) * time.Millisecond
			}
			if now.Sub(st.LastUpdate) <= timeout {
				continue
			}
			logger.Warn("Aborting timed-out transaction",
				zap.String("txn_id", txnID),
				zap.Int32("timeout_ms", st.TimeoutMs))
			st.State = txnStatePrepareAbort
			st.LastUpdate = now
			if err := c.persistLocked(txnID, st); err != nil {
				logger.Warn("Janitor failed to persist abort decision", zap.String("txn_id", txnID), zap.Error(err))
				continue
			}
			if err := c.completeTxnLocked(txnID, st, false); err != nil {
				logger.Warn("Janitor failed to abort transaction", zap.String("txn_id", txnID), zap.Error(err))
			}
		case txnStatePrepareCommit:
			if err := c.completeTxnLocked(txnID, st, true); err != nil {
				logger.Warn("Janitor retry of commit completion failed", zap.String("txn_id", txnID), zap.Error(err))
			}
		case txnStatePrepareAbort:
			if err := c.completeTxnLocked(txnID, st, false); err != nil {
				logger.Warn("Janitor retry of abort completion failed", zap.String("txn_id", txnID), zap.Error(err))
			}
		}
	}
}
