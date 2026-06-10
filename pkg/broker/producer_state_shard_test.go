package broker

import (
	"sync"
	"testing"
)

// TestProducerStateShardedSemantics verifies that the sharded producer-state
// manager preserves the dedup and epoch-fencing semantics of the previous
// single-mutex implementation.
func TestProducerStateShardedSemantics(t *testing.T) {
	m := newProducerStateManager()

	// First contact: any starting sequence is accepted.
	dup, _, err := m.check("p1", "t", 0, 7)
	if err != nil || dup {
		t.Fatalf("first contact: dup=%v err=%v, want new", dup, err)
	}
	m.record("p1", "t", 0, 7, 100)

	// Same sequence again: duplicate, original offset returned.
	dup, off, err := m.check("p1", "t", 0, 7)
	if err != nil || !dup || off != 100 {
		t.Fatalf("retry: dup=%v off=%d err=%v, want dup at 100", dup, off, err)
	}

	// Next sequence is new.
	dup, _, err = m.check("p1", "t", 0, 8)
	if err != nil || dup {
		t.Fatalf("next seq: dup=%v err=%v, want new", dup, err)
	}

	// Gap is out-of-order.
	if _, _, err := m.check("p1", "t", 0, 10); err == nil {
		t.Fatal("sequence gap must be rejected")
	}

	// Per-partition isolation under the same producer.
	dup, _, err = m.check("p1", "t", 1, 0)
	if err != nil || dup {
		t.Fatalf("other partition: dup=%v err=%v, want new", dup, err)
	}

	// Epoch fencing.
	if err := m.checkEpoch("txn-1", 3); err != nil {
		t.Fatalf("first epoch: %v", err)
	}
	if err := m.checkEpoch("txn-1", 2); err == nil {
		t.Fatal("older epoch must be fenced")
	}
	if err := m.checkEpoch("txn-1", 3); err != nil {
		t.Fatalf("equal epoch must pass: %v", err)
	}
	m.observeEpoch("txn-1", 5)
	if err := m.checkEpoch("txn-1", 4); err == nil {
		t.Fatal("epoch below observed must be fenced")
	}
}

// TestProducerStateShardedConcurrency hammers the manager from many
// goroutines with distinct producer IDs (which map onto different shards)
// and validates per-producer sequence bookkeeping stays exact.
func TestProducerStateShardedConcurrency(t *testing.T) {
	m := newProducerStateManager()
	const producers = 64
	const seqs = 200

	var wg sync.WaitGroup
	errs := make(chan error, producers)
	for i := 0; i < producers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			pid := "pid-" + itoa(i)
			for s := int64(0); s < seqs; s++ {
				dup, _, err := m.check(pid, "topic", int32(i%8), s)
				if err != nil {
					errs <- err
					return
				}
				if dup {
					errs <- &errOutOfOrderSequence{expected: s, got: s}
					return
				}
				m.record(pid, "topic", int32(i%8), s, s)
			}
			// A retry of the final sequence must be detected as a duplicate
			// with the recorded offset.
			dup, off, err := m.check(pid, "topic", int32(i%8), seqs-1)
			if err != nil || !dup || off != seqs-1 {
				errs <- &errOutOfOrderSequence{expected: seqs - 1, got: off}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent producer state error: %v", err)
	}
}
