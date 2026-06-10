package broker

import (
	"fmt"
	"sync"
	"time"
)

// producerStateManager implements idempotent-producer deduplication. Each
// producer session carries a unique producer ID and a monotonically
// increasing sequence number per partition; retries of an already-appended
// message are detected by sequence number and answered with the original
// offset instead of being appended again.
type producerStateManager struct {
	mu        sync.Mutex
	producers map[string]*producerState

	// epochs tracks the highest producer epoch seen per producer ID, for
	// zombie fencing on the data path: a transactional produce carrying an
	// epoch lower than the highest one this broker has observed is rejected.
	// Epochs are learned from (a) InitProducerId served locally, (b)
	// transactional produces, and (c) WriteTxnMarker requests; a partition
	// leader that has seen none of these for a pid accepts any epoch
	// (documented simplification vs Kafka, where the coordinator's
	// bumped-epoch markers reach every partition before InitProducerId
	// returns).
	epochs map[string]int32

	// expiry removes idle producer sessions; a producer that has been silent
	// this long loses dedup protection (matching Kafka's
	// producer.id.expiration.ms behavior).
	expiry time.Duration
}

type producerState struct {
	lastSeen   time.Time
	partitions map[string]*partitionSequence // topic-partition -> sequence state
}

type partitionSequence struct {
	lastSequence int64
	lastOffset   int64
}

// errOutOfOrderSequence indicates a gap in producer sequence numbers — a
// previous message was lost between producer and broker, so appending this
// one would silently drop data from the stream.
type errOutOfOrderSequence struct {
	expected, got int64
}

func (e *errOutOfOrderSequence) Error() string {
	return fmt.Sprintf("out of order sequence: expected %d, got %d", e.expected, e.got)
}

func newProducerStateManager() *producerStateManager {
	return &producerStateManager{
		producers: make(map[string]*producerState),
		epochs:    make(map[string]int32),
		expiry:    15 * time.Minute,
	}
}

// checkEpoch fences zombie transactional producers at the data path: it
// rejects an epoch lower than the highest one observed for the producer ID
// and records a higher one. Equal epochs always pass.
func (m *producerStateManager) checkEpoch(producerID string, epoch int32) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if current, ok := m.epochs[producerID]; ok && epoch < current {
		return fmt.Errorf("fenced: producer epoch %d is older than current epoch %d for producer %s",
			epoch, current, producerID)
	} else if !ok || epoch > current {
		m.epochs[producerID] = epoch
	}
	return nil
}

// observeEpoch raises the known epoch for a producer ID without validating
// (used when the coordinator bumps an epoch or a txn marker carries one).
func (m *producerStateManager) observeEpoch(producerID string, epoch int32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if current, ok := m.epochs[producerID]; !ok || epoch > current {
		m.epochs[producerID] = epoch
	}
}

// check inspects an incoming (producerID, sequence) for a partition.
// Returns (isDuplicate, originalOffset, error). A sequence exactly one past
// the last accepted one is new; equal or lower is a duplicate; a gap is an
// out-of-order error the producer must handle by re-establishing itself.
func (m *producerStateManager) check(producerID, topic string, partition int32, sequence int64) (bool, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	ps, ok := m.producers[producerID]
	if !ok {
		// First contact from this producer: any starting sequence is
		// accepted (supports producers resuming after broker restart).
		return false, 0, nil
	}
	ps.lastSeen = time.Now()

	key := partitionKey(topic, partition)
	seq, ok := ps.partitions[key]
	if !ok {
		return false, 0, nil
	}

	switch {
	case sequence == seq.lastSequence:
		return true, seq.lastOffset, nil
	case sequence < seq.lastSequence:
		// An older retry; we no longer have its offset, but it is certainly
		// already appended. Reply with the last known offset.
		return true, seq.lastOffset, nil
	case sequence == seq.lastSequence+1:
		return false, 0, nil
	default:
		return false, 0, &errOutOfOrderSequence{expected: seq.lastSequence + 1, got: sequence}
	}
}

// record stores the accepted (sequence, offset) pair after a successful
// append.
func (m *producerStateManager) record(producerID, topic string, partition int32, sequence, offset int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	ps, ok := m.producers[producerID]
	if !ok {
		ps = &producerState{partitions: make(map[string]*partitionSequence)}
		m.producers[producerID] = ps
	}
	ps.lastSeen = time.Now()
	ps.partitions[partitionKey(topic, partition)] = &partitionSequence{
		lastSequence: sequence,
		lastOffset:   offset,
	}
}

// expireIdle removes producer sessions idle longer than the expiry window.
func (m *producerStateManager) expireIdle() {
	m.mu.Lock()
	defer m.mu.Unlock()

	cutoff := time.Now().Add(-m.expiry)
	for id, ps := range m.producers {
		if ps.lastSeen.Before(cutoff) {
			delete(m.producers, id)
		}
	}
}
