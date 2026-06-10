package broker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"go.uber.org/zap"

	logpkg "github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/logger"
)

// Partition-side transaction tracking.
//
// The LEADER of every partition tracks the transactions currently open in it:
// for each producer ID, the exact offsets that producer's transaction has
// written since it began. This state powers:
//
//   - LSO (last stable offset): the first offset still held by an open
//     transaction. read_committed consumers never read past it.
//   - Aborted-offset filtering: once an abort marker lands, the transaction's
//     offsets move to an aborted set that read_committed consumers skip.
//
// Durability: the state is persisted as a small JSON sidecar
// ("txn-state.json") in the partition's log directory, rewritten atomically
// (temp + rename). It is rewritten on every transactional append and on every
// marker. (This is slightly more eager than strictly required, but it makes
// crash recovery exact: an aborted transaction's full offset list survives a
// restart, so read_committed never serves aborted records. Gofka data records
// do not embed a producer ID, so the offsets could not be reconstructed from
// the log alone.)
//
// SIMPLIFICATION vs Kafka: only the broker that led the partition while the
// transaction was open has the sidecar. If leadership fails over to a
// follower mid-transaction, the new leader has no open-txn state (its LSO ==
// HW and aborted records produced before the failover are not filtered).
// Kafka rebuilds this from producer snapshots + log scan; out of scope here.

// txnSidecarFilename is the per-partition transaction-state file, stored next
// to the partition's log segments.
const txnSidecarFilename = "txn-state.json"

// openTxn is one open transaction in a partition.
type openTxn struct {
	Epoch       int32   `json:"epoch"`
	FirstOffset int64   `json:"first_offset"`
	Offsets     []int64 `json:"offsets"`
}

// txnSidecar is the JSON shape persisted to txn-state.json.
type txnSidecar struct {
	Open    map[string]*openTxn `json:"open"`    // producerID -> open txn
	Aborted []int64             `json:"aborted"` // offsets of aborted txn records
}

// partitionTxnState is the in-memory transaction state of one led partition.
type partitionTxnState struct {
	mu      sync.Mutex
	path    string // sidecar file path
	open    map[string]*openTxn
	aborted map[int64]bool
}

// txnMarker is the JSON payload of a transaction control record.
type txnMarker struct {
	Pid    string `json:"pid"`
	Epoch  int32  `json:"epoch"`
	Commit bool   `json:"commit"`
}

// txnPartitionTracker holds per-partition transaction state for partitions
// this broker leads, loaded lazily from the sidecar on first access.
type txnPartitionTracker struct {
	mu     sync.Mutex
	broker *Broker
	states map[string]*partitionTxnState // logKey(topic, partition)
}

func newTxnPartitionTracker(b *Broker) *txnPartitionTracker {
	return &txnPartitionTracker{
		broker: b,
		states: make(map[string]*partitionTxnState),
	}
}

// stateFor returns (lazily loading from the sidecar) the transaction state of
// one partition.
func (t *txnPartitionTracker) stateFor(topic string, partition int32) *partitionTxnState {
	key := logKey(topic, partition)
	t.mu.Lock()
	defer t.mu.Unlock()
	if st, ok := t.states[key]; ok {
		return st
	}
	dir := filepath.Join(t.broker.logDir, topic, fmt.Sprintf("partition-%d", partition))
	st := loadPartitionTxnState(filepath.Join(dir, txnSidecarFilename))
	t.states[key] = st
	return st
}

// loadPartitionTxnState reads a sidecar file; a missing or corrupt file
// yields empty state (no open transactions, nothing aborted).
func loadPartitionTxnState(path string) *partitionTxnState {
	st := &partitionTxnState{
		path:    path,
		open:    make(map[string]*openTxn),
		aborted: make(map[int64]bool),
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return st
	}
	var sc txnSidecar
	if err := json.Unmarshal(data, &sc); err != nil {
		logger.Warn("Ignoring corrupt txn sidecar", zap.String("path", path), zap.Error(err))
		return st
	}
	if sc.Open != nil {
		st.open = sc.Open
	}
	for _, off := range sc.Aborted {
		st.aborted[off] = true
	}
	return st
}

// persistLocked atomically rewrites the sidecar. Aborted offsets below
// baseOffset (already deleted from the log by retention/compaction) are
// pruned first. Caller holds st.mu.
func (st *partitionTxnState) persistLocked(baseOffset int64) error {
	sc := txnSidecar{Open: st.open}
	for off := range st.aborted {
		if off < baseOffset {
			delete(st.aborted, off)
			continue
		}
		sc.Aborted = append(sc.Aborted, off)
	}
	data, err := json.Marshal(&sc)
	if err != nil {
		return fmt.Errorf("failed to marshal txn sidecar: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(st.path), 0755); err != nil {
		return fmt.Errorf("failed to create partition dir for txn sidecar: %w", err)
	}
	return writeFileAtomic(st.path, data)
}

// trackProduce records one transactional append in the open-transaction
// table (creating the entry, and thereby pinning the LSO, on the
// transaction's first offset in this partition) and persists the sidecar.
func (t *txnPartitionTracker) trackProduce(topic string, partition int32, pid string, epoch int32, offset int64) error {
	st := t.stateFor(topic, partition)
	st.mu.Lock()
	defer st.mu.Unlock()

	o, ok := st.open[pid]
	if !ok {
		o = &openTxn{Epoch: epoch, FirstOffset: offset}
		st.open[pid] = o
	}
	o.Epoch = epoch
	o.Offsets = append(o.Offsets, offset)
	return st.persistLocked(t.baseOffset(topic, partition))
}

// applyMarker closes pid's open transaction in the partition: commit simply
// removes the entry; abort moves its offsets into the aborted set. Idempotent
// (a retried marker for an unknown pid is a no-op).
func (t *txnPartitionTracker) applyMarker(topic string, partition int32, pid string, commit bool) error {
	st := t.stateFor(topic, partition)
	st.mu.Lock()
	defer st.mu.Unlock()

	o, ok := st.open[pid]
	if !ok {
		return nil
	}
	delete(st.open, pid)
	if !commit {
		for _, off := range o.Offsets {
			st.aborted[off] = true
		}
	}
	return st.persistLocked(t.baseOffset(topic, partition))
}

// hasOpenTxn reports whether pid has an open transaction in the partition.
func (t *txnPartitionTracker) hasOpenTxn(topic string, partition int32, pid string) bool {
	st := t.stateFor(topic, partition)
	st.mu.Lock()
	defer st.mu.Unlock()
	_, ok := st.open[pid]
	return ok
}

// lastStableOffset computes the partition LSO given its high-watermark:
// min(first offset of every open transaction), or the HW when none is open.
func (t *txnPartitionTracker) lastStableOffset(topic string, partition int32, hw int64) int64 {
	st := t.stateFor(topic, partition)
	st.mu.Lock()
	defer st.mu.Unlock()

	lso := hw
	for _, o := range st.open {
		if o.FirstOffset < lso {
			lso = o.FirstOffset
		}
	}
	return lso
}

// abortedSnapshot returns a copy of the partition's aborted-offset set.
func (t *txnPartitionTracker) abortedSnapshot(topic string, partition int32) map[int64]bool {
	st := t.stateFor(topic, partition)
	st.mu.Lock()
	defer st.mu.Unlock()
	out := make(map[int64]bool, len(st.aborted))
	for off := range st.aborted {
		out[off] = true
	}
	return out
}

// baseOffset returns the partition log's base offset (0 when the log is not
// open locally), used to prune aborted offsets that fell off the log.
func (t *txnPartitionTracker) baseOffset(topic string, partition int32) int64 {
	if plog := t.broker.getLog(topic, partition); plog != nil {
		return plog.GetBaseOffset()
	}
	return 0
}

// LastStableOffset returns the partition's last stable offset: the first
// offset still held by an open transaction, or the high-watermark when no
// transaction is open. read_committed consumers never read at or past it.
func (b *Broker) LastStableOffset(topic string, partition int32) int64 {
	hw := b.replicationManager.GetHighWatermark(topic, partition)
	return b.txnPartitions.lastStableOffset(topic, partition, hw)
}

// writeTxnMarkerLocal appends a commit/abort control record for pid's open
// transaction in a partition this broker leads, then closes the transaction
// in the open-txn table (advancing the LSO). If pid has no open transaction
// in the partition (it never produced there, or the marker is a retry) no
// control record is appended and the call is an idempotent no-op.
func (b *Broker) writeTxnMarkerLocal(topic string, partition int32, pid string, epoch int32, commit bool) error {
	p, _ := b.metadataStore.GetPartition(topic, partition)
	if p == nil {
		return fmt.Errorf("partition %s-%d not found", topic, partition)
	}
	if p.Leader != b.nodeID {
		return fmt.Errorf("not leader for partition %s-%d (leader is %s)", topic, partition, p.Leader)
	}

	// Markers always raise this broker's epoch knowledge for the producer,
	// fencing zombies that later produce here with an older epoch.
	b.producerState.observeEpoch(pid, epoch)

	if !b.txnPartitions.hasOpenTxn(topic, partition, pid) {
		return nil
	}

	value, err := json.Marshal(&txnMarker{Pid: pid, Epoch: epoch, Commit: commit})
	if err != nil {
		return fmt.Errorf("failed to marshal txn marker: %w", err)
	}

	plog, err := b.getOrCreateLogForPartition(topic, partition)
	if err != nil {
		return fmt.Errorf("failed to open log for txn marker: %w", err)
	}
	offset, err := plog.AppendKeyedWithAttrs(nil, value, logpkg.AttrsWithControl(0))
	if err != nil {
		return fmt.Errorf("failed to append txn marker: %w", err)
	}
	b.replicationManager.OnLeaderAppend(topic, partition)

	if err := b.txnPartitions.applyMarker(topic, partition, pid, commit); err != nil {
		return err
	}

	logger.Info("Wrote transaction marker",
		zap.String("topic", topic),
		zap.Int32("partition", partition),
		zap.String("pid", pid),
		zap.Int32("epoch", epoch),
		zap.Bool("commit", commit),
		zap.Int64("offset", offset))
	return nil
}
