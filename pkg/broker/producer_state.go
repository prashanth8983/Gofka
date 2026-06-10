package broker

import (
	"fmt"
	"hash/fnv"
	"strconv"
	"sync"
	"time"
)

// producerStateShardCount is the number of independently locked shards the
// producer-state table is split across. Producer IDs are hashed onto shards,
// so produces from different producers never contend on the same mutex (a
// single global mutex here serialized every idempotent produce across all
// partitions).
const producerStateShardCount = 32

// producerStateManager implements idempotent-producer deduplication. Each
// producer session carries a unique producer ID and a monotonically
// increasing sequence number per partition; retries of an already-appended
// message are detected by sequence number and answered with the original
// offset instead of being appended again.
//
// State is sharded by producer ID so concurrent producers proceed in
// parallel; all state for one producer ID lives in exactly one shard, which
// preserves the per-producer check/record/epoch semantics of the previous
// single-mutex implementation.
type producerStateManager struct {
	shards [producerStateShardCount]producerStateShard

	// expiry removes idle producer sessions; a producer that has been silent
	// this long loses dedup protection (matching Kafka's
	// producer.id.expiration.ms behavior). Immutable after construction.
	expiry time.Duration
}

// producerStateShard holds the dedup sessions and observed epochs for the
// subset of producer IDs that hash onto it.
type producerStateShard struct {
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
	m := &producerStateManager{
		expiry: 15 * time.Minute,
	}
	for i := range m.shards {
		m.shards[i].producers = make(map[string]*producerState)
		m.shards[i].epochs = make(map[string]int32)
	}
	return m
}

// shard returns the shard owning all state for the given producer ID.
func (m *producerStateManager) shard(producerID string) *producerStateShard {
	h := fnv.New32a()
	h.Write([]byte(producerID))
	return &m.shards[h.Sum32()%producerStateShardCount]
}

// sequenceKey builds the per-producer partition key ("topic-partition").
// It is local to the producer-state tables, so it only needs to be
// consistent with itself.
func sequenceKey(topic string, partition int32) string {
	return topic + "-" + strconv.FormatInt(int64(partition), 10)
}

// checkEpoch fences zombie transactional producers at the data path: it
// rejects an epoch lower than the highest one observed for the producer ID
// and records a higher one. Equal epochs always pass.
func (m *producerStateManager) checkEpoch(producerID string, epoch int32) error {
	s := m.shard(producerID)
	s.mu.Lock()
	defer s.mu.Unlock()

	if current, ok := s.epochs[producerID]; ok && epoch < current {
		return fmt.Errorf("fenced: producer epoch %d is older than current epoch %d for producer %s",
			epoch, current, producerID)
	} else if !ok || epoch > current {
		s.epochs[producerID] = epoch
	}
	return nil
}

// observeEpoch raises the known epoch for a producer ID without validating
// (used when the coordinator bumps an epoch or a txn marker carries one).
func (m *producerStateManager) observeEpoch(producerID string, epoch int32) {
	s := m.shard(producerID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, ok := s.epochs[producerID]; !ok || epoch > current {
		s.epochs[producerID] = epoch
	}
}

// check inspects an incoming (producerID, sequence) for a partition.
// Returns (isDuplicate, originalOffset, error). A sequence exactly one past
// the last accepted one is new; equal or lower is a duplicate; a gap is an
// out-of-order error the producer must handle by re-establishing itself.
func (m *producerStateManager) check(producerID, topic string, partition int32, sequence int64) (bool, int64, error) {
	s := m.shard(producerID)
	s.mu.Lock()
	defer s.mu.Unlock()

	ps, ok := s.producers[producerID]
	if !ok {
		// First contact from this producer: any starting sequence is
		// accepted (supports producers resuming after broker restart).
		return false, 0, nil
	}
	ps.lastSeen = time.Now()

	key := sequenceKey(topic, partition)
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
	s := m.shard(producerID)
	s.mu.Lock()
	defer s.mu.Unlock()

	ps, ok := s.producers[producerID]
	if !ok {
		ps = &producerState{partitions: make(map[string]*partitionSequence)}
		s.producers[producerID] = ps
	}
	ps.lastSeen = time.Now()
	ps.partitions[sequenceKey(topic, partition)] = &partitionSequence{
		lastSequence: sequence,
		lastOffset:   offset,
	}
}

// expireIdle removes producer sessions idle longer than the expiry window.
func (m *producerStateManager) expireIdle() {
	cutoff := time.Now().Add(-m.expiry)
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.Lock()
		for id, ps := range s.producers {
			if ps.lastSeen.Before(cutoff) {
				delete(s.producers, id)
			}
		}
		s.mu.Unlock()
	}
}
