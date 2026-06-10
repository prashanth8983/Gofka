// Transactional producer: the client side of Gofka's exactly-once-semantics
// (EOS) support. A TransactionalProducer wraps the idempotent Producer and
// drives the broker's transaction protocol:
//
//	InitTransactions  -> InitProducerId   (session + epoch, fences zombies)
//	BeginTransaction  -> local state only
//	Produce           -> AddPartitionsToTxn (first touch) + transactional produce
//	SendOffsetsToTransaction -> TxnOffsetCommit (consume-transform-produce EOS)
//	CommitTransaction / AbortTransaction -> EndTxn
//
// Fencing semantics match Kafka: when a second producer calls
// InitTransactions with the same transactional id, the broker bumps the
// epoch and every operation of the older producer fails. The first such
// failure marks this producer permanently failed — all subsequent operations
// return ErrProducerFenced and the application must create a new producer.
package client

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrProducerFenced is returned by every operation of a transactional
// producer that has been fenced by a newer producer session with the same
// transactional id. The producer is permanently failed; create a new one.
var ErrProducerFenced = errors.New("transactional producer fenced by a newer session with the same transactional id")

// ErrNoTransactionInProgress is returned when an operation that requires an
// open transaction (Produce, SendOffsetsToTransaction, Commit/Abort) is
// called outside BeginTransaction/CommitTransaction.
var ErrNoTransactionInProgress = errors.New("no transaction in progress: call BeginTransaction first")

// ErrTransactionInProgress is returned by BeginTransaction when the previous
// transaction has not been committed or aborted yet.
var ErrTransactionInProgress = errors.New("a transaction is already in progress: commit or abort it first")

// ErrNotInitialized is returned when a transactional operation is attempted
// before InitTransactions has registered the session with the broker.
var ErrNotInitialized = errors.New("transactional producer not initialized: call InitTransactions first")

// TxnProducerConfig configures a TransactionalProducer.
type TxnProducerConfig struct {
	// TransactionalID is the stable identity of this producer across
	// restarts. All sessions sharing an id are serialized by epoch: a new
	// session fences every older one. Required.
	TransactionalID string
	// TransactionTimeout bounds how long a transaction may stay open before
	// the broker's janitor aborts it. Zero means the broker default (60s).
	TransactionTimeout time.Duration
	// ProducerConfig configures the underlying idempotent producer
	// (acks, timeout, retries, compression, security, ...).
	ProducerConfig
}

// TransactionalProducer is a producer whose sends are grouped into atomic
// transactions, optionally together with consumer-offset commits
// (consume-transform-produce). Not safe for concurrent use of the
// transaction lifecycle methods; concurrent Produce calls inside one open
// transaction are safe (they serialize per partition like the Producer).
type TransactionalProducer struct {
	producer      *Producer
	clusterClient *ClusterClient

	txnID     string
	timeoutMs int32

	mu          sync.Mutex
	pid         string // broker-assigned producer id (the txn id, server-side)
	epoch       int32
	initialized bool
	inTxn       bool
	fenced      bool
	closed      bool

	// txnPartitions tracks the (topic, partition) pairs already registered
	// with the coordinator for the CURRENT transaction; cleared on EndTxn.
	txnPartitions map[string]map[int32]bool
}

// NewTransactionalProducer creates a transactional producer on top of the
// given cluster client. cfg.TransactionalID is required. The producer is not
// usable until InitTransactions has been called.
func NewTransactionalProducer(cc *ClusterClient, cfg *TxnProducerConfig) (*TransactionalProducer, error) {
	if cc == nil {
		return nil, fmt.Errorf("cluster client is required")
	}
	if cfg == nil || cfg.TransactionalID == "" {
		return nil, fmt.Errorf("a non-empty TransactionalID is required")
	}
	pcfg := cfg.ProducerConfig
	if pcfg.Acks == 0 && pcfg.Timeout == 0 && pcfg.Retries == 0 && pcfg.Compression == "" {
		// No producer tuning supplied: use the Producer defaults.
		pcfg = ProducerConfig{Acks: 1, Timeout: 30 * time.Second, Retries: 3, Compression: "none"}
	}
	var timeoutMs int32
	if cfg.TransactionTimeout > 0 {
		timeoutMs = int32(cfg.TransactionTimeout / time.Millisecond)
	}
	return &TransactionalProducer{
		producer:      NewProducer(cc, &pcfg),
		clusterClient: cc,
		txnID:         cfg.TransactionalID,
		timeoutMs:     timeoutMs,
		txnPartitions: make(map[string]map[int32]bool),
	}, nil
}

// failIfFenced converts a broker error into the permanent ErrProducerFenced
// state when it indicates an epoch conflict. Callers must hold p.mu.
func (p *TransactionalProducer) failIfFencedLocked(err error) error {
	if err == nil {
		return nil
	}
	if isFencedError(err) {
		p.fenced = true
		return fmt.Errorf("%w (%v)", ErrProducerFenced, err)
	}
	return err
}

// InitTransactions registers (or resumes) the producer session with the
// broker, obtaining the producer id and a fresh epoch that fences every
// earlier session with the same transactional id. Must be called exactly
// once, before the first BeginTransaction. Any transaction left open by a
// previous session is aborted by the broker.
func (p *TransactionalProducer) InitTransactions() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fenced {
		return ErrProducerFenced
	}
	if p.closed {
		return fmt.Errorf("producer is closed")
	}
	if p.initialized {
		return fmt.Errorf("InitTransactions already called for transactional id %q", p.txnID)
	}

	pid, epoch, err := p.clusterClient.InitProducerID(p.txnID, p.timeoutMs)
	if err != nil {
		return p.failIfFencedLocked(fmt.Errorf("init transactions: %w", err))
	}
	p.pid = pid
	p.epoch = epoch
	p.initialized = true
	return nil
}

// BeginTransaction starts a new transaction locally. It errors if a
// transaction is already open or InitTransactions has not been called.
func (p *TransactionalProducer) BeginTransaction() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case p.fenced:
		return ErrProducerFenced
	case p.closed:
		return fmt.Errorf("producer is closed")
	case !p.initialized:
		return ErrNotInitialized
	case p.inTxn:
		return ErrTransactionInProgress
	}
	p.inTxn = true
	return nil
}

// checkInTxn snapshots the session state for a data-path operation.
func (p *TransactionalProducer) checkInTxn() (pid string, epoch int32, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case p.fenced:
		return "", 0, ErrProducerFenced
	case p.closed:
		return "", 0, fmt.Errorf("producer is closed")
	case !p.initialized:
		return "", 0, ErrNotInitialized
	case !p.inTxn:
		return "", 0, ErrNoTransactionInProgress
	}
	return p.pid, p.epoch, nil
}

// ensurePartitionInTxn registers (topic, partition) with the transaction
// coordinator the first time the current transaction touches it.
func (p *TransactionalProducer) ensurePartitionInTxn(topic string, partition int32, pid string, epoch int32) error {
	p.mu.Lock()
	if p.txnPartitions[topic][partition] {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()

	// AddPartitionsToTxn outside the lock (network round-trip). A duplicate
	// registration caused by a race is harmless (the coordinator dedups).
	if err := p.clusterClient.AddPartitionsToTxn(p.txnID, pid, epoch, topic, []int32{partition}); err != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.failIfFencedLocked(fmt.Errorf("add partition %s-%d to txn: %w", topic, partition, err))
	}

	p.mu.Lock()
	if p.txnPartitions[topic] == nil {
		p.txnPartitions[topic] = make(map[int32]bool)
	}
	p.txnPartitions[topic][partition] = true
	p.mu.Unlock()
	return nil
}

// Produce sends one record inside the current transaction, selecting the
// partition from the key exactly like Producer.ProduceWithKey (keyed records
// hash; nil keys round-robin). Returns the assigned offset. The record only
// becomes visible to read_committed consumers after CommitTransaction.
func (p *TransactionalProducer) Produce(topic string, key, value []byte) (int64, error) {
	numPartitions, err := p.producer.partitionCount(topic)
	if err != nil {
		return 0, err
	}
	partition := p.producer.partitionFor(key, numPartitions)
	return p.ProduceToPartition(topic, partition, key, value)
}

// ProduceToPartition sends one record to an explicit partition inside the
// current transaction. The first send to each (topic, partition) registers
// it with the transaction coordinator (AddPartitionsToTxn) before the data
// is produced, and every produce goes to the partition leader.
func (p *TransactionalProducer) ProduceToPartition(topic string, partition int32, key, value []byte) (int64, error) {
	pid, epoch, err := p.checkInTxn()
	if err != nil {
		return 0, err
	}
	if err := p.ensurePartitionInTxn(topic, partition, pid, epoch); err != nil {
		return 0, err
	}

	opts := &produceOpts{txnID: p.txnID, epoch: epoch}
	if key != nil {
		opts.keys = [][]byte{key}
	}
	offset, err := p.producer.produceToPartitionOpts(topic, partition, [][]byte{value}, opts)
	if err != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		return 0, p.failIfFencedLocked(err)
	}
	return offset, nil
}

// SendOffsetsToTransaction stages consumer-offset commits inside the current
// transaction (the consume-transform-produce EOS pattern): the offsets are
// applied atomically with the produced records when the transaction commits,
// and discarded if it aborts. offsets maps topic -> partition -> NEXT offset
// to consume (i.e. last processed offset + 1, matching CommitOffset).
func (p *TransactionalProducer) SendOffsetsToTransaction(groupID string, offsets map[string]map[int32]int64) error {
	pid, epoch, err := p.checkInTxn()
	if err != nil {
		return err
	}
	for topic, parts := range offsets {
		for partition, offset := range parts {
			if err := p.clusterClient.TxnOffsetCommit(p.txnID, pid, epoch, groupID, topic, partition, offset); err != nil {
				p.mu.Lock()
				err = p.failIfFencedLocked(fmt.Errorf("stage offset %s-%d=%d for group %q: %w",
					topic, partition, offset, groupID, err))
				p.mu.Unlock()
				return err
			}
		}
	}
	return nil
}

// CommitTransaction commits the current transaction: the coordinator writes
// commit markers to every registered partition (making the records visible
// to read_committed consumers) and applies any staged consumer offsets. On
// failure the transaction stays open so the caller can retry the commit or
// abort — unless the producer was fenced, which is permanent.
func (p *TransactionalProducer) CommitTransaction() error {
	return p.endTransaction(true)
}

// AbortTransaction aborts the current transaction: abort markers hide all
// records produced in it from read_committed consumers and staged offsets
// are discarded. On failure the transaction stays open for a retry — unless
// the producer was fenced, which is permanent.
func (p *TransactionalProducer) AbortTransaction() error {
	return p.endTransaction(false)
}

func (p *TransactionalProducer) endTransaction(commit bool) error {
	pid, epoch, err := p.checkInTxn()
	if err != nil {
		return err
	}

	if err := p.clusterClient.EndTxn(p.txnID, pid, epoch, commit); err != nil {
		// Surface the error and keep the transaction open: the caller may
		// retry the commit/abort. Fencing is terminal.
		p.mu.Lock()
		defer p.mu.Unlock()
		verb := "commit"
		if !commit {
			verb = "abort"
		}
		return p.failIfFencedLocked(fmt.Errorf("%s transaction: %w", verb, err))
	}

	p.mu.Lock()
	p.inTxn = false
	p.txnPartitions = make(map[string]map[int32]bool)
	p.mu.Unlock()
	return nil
}

// Epoch returns the producer epoch of the current session (valid after
// InitTransactions).
func (p *TransactionalProducer) Epoch() int32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.epoch
}

// Close aborts any open transaction (best effort) and releases the
// underlying producer's connections. The shared ClusterClient is NOT closed.
func (p *TransactionalProducer) Close() error {
	p.mu.Lock()
	open := p.inTxn && !p.fenced && !p.closed
	p.closed = true
	p.mu.Unlock()

	if open {
		// Best-effort: a failed abort here is dropped; the broker janitor
		// will time the transaction out and abort it server-side.
		p.mu.Lock()
		pid, epoch := p.pid, p.epoch
		p.mu.Unlock()
		_ = p.clusterClient.EndTxn(p.txnID, pid, epoch, false)
		p.mu.Lock()
		p.inTxn = false
		p.mu.Unlock()
	}
	return p.producer.Close()
}
