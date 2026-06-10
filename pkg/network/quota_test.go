package network

import (
	"testing"
	"time"
)

// fakeClock is an injectable clock for quotaManager tests.
type fakeClock struct {
	t time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time          { return c.t }
func (c *fakeClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestQuotaManager(cfg quotaConfig, clock *fakeClock) *quotaManager {
	q := newQuotaManager(cfg)
	q.now = clock.Now
	return q
}

// durationApprox reports whether got is within tolerance of want.
func durationApprox(got, want, tolerance time.Duration) bool {
	diff := got - want
	if diff < 0 {
		diff = -diff
	}
	return diff <= tolerance
}

func TestQuotaBurstThenThrottle(t *testing.T) {
	const rate = 1000
	clock := newFakeClock()
	q := newTestQuotaManager(quotaConfig{ProduceBytesPerSec: rate}, clock)

	// A fresh bucket holds one full burst: rate bytes go through instantly.
	if d := q.throttle("alice", rate, true); d != 0 {
		t.Fatalf("first burst of %d bytes throttled by %v, want 0", rate, d)
	}

	// Another full rate immediately afterwards owes one full second.
	d := q.throttle("alice", rate, true)
	if !durationApprox(d, time.Second, 50*time.Millisecond) {
		t.Fatalf("second burst throttled by %v, want ~1s", d)
	}
}

func TestQuotaDeficitCappedAtOneBurst(t *testing.T) {
	const rate = 1000
	clock := newFakeClock()
	q := newTestQuotaManager(quotaConfig{ProduceBytesPerSec: rate}, clock)

	// A single oversized request may not push the bucket below -burst, so the
	// delay caps at one second.
	d := q.throttle("alice", 10*rate, true)
	if !durationApprox(d, time.Second, 50*time.Millisecond) {
		t.Fatalf("oversized request throttled by %v, want ~1s (one burst)", d)
	}
}

func TestQuotaRefillOverTime(t *testing.T) {
	const rate = 1000
	clock := newFakeClock()
	q := newTestQuotaManager(quotaConfig{FetchBytesPerSec: rate}, clock)

	// Drain the burst, then overdraw by one full burst (delay ~1s).
	if d := q.throttle("bob", rate, false); d != 0 {
		t.Fatalf("initial burst throttled by %v, want 0", d)
	}
	if d := q.throttle("bob", rate, false); !durationApprox(d, time.Second, 50*time.Millisecond) {
		t.Fatalf("overdraw throttled by %v, want ~1s", d)
	}

	// After 1.5s the bucket refills from -rate to +rate/2, so rate/2 bytes
	// pass without throttling...
	clock.Advance(1500 * time.Millisecond)
	if d := q.throttle("bob", rate/2, false); d != 0 {
		t.Fatalf("after 1.5s refill, %d bytes throttled by %v, want 0", rate/2, d)
	}
	// ...and the very next byte chunk overdraws again proportionally.
	if d := q.throttle("bob", rate/2, false); !durationApprox(d, 500*time.Millisecond, 50*time.Millisecond) {
		t.Fatalf("post-refill overdraw throttled by %v, want ~500ms", d)
	}

	// A long idle period refills to exactly one burst, never more.
	clock.Advance(time.Hour)
	if d := q.throttle("bob", rate, false); d != 0 {
		t.Fatalf("burst after long idle throttled by %v, want 0", d)
	}
	if d := q.throttle("bob", rate, false); !durationApprox(d, time.Second, 50*time.Millisecond) {
		t.Fatalf("bucket accumulated more than one burst while idle: delay %v, want ~1s", d)
	}
}

func TestQuotaUnlimitedNeverThrottles(t *testing.T) {
	clock := newFakeClock()
	q := newTestQuotaManager(quotaConfig{}, clock) // both rates 0 = unlimited

	for i := 0; i < 100; i++ {
		if d := q.throttle("anyone", 1<<30, true); d != 0 {
			t.Fatalf("unlimited produce quota throttled by %v", d)
		}
		if d := q.throttle("anyone", 1<<30, false); d != 0 {
			t.Fatalf("unlimited fetch quota throttled by %v", d)
		}
	}
}

func TestQuotaPrincipalIsolation(t *testing.T) {
	const rate = 1000
	clock := newFakeClock()
	q := newTestQuotaManager(quotaConfig{ProduceBytesPerSec: rate}, clock)

	// alice exhausts her bucket; bob must still have his full burst.
	q.throttle("alice", rate, true)
	q.throttle("alice", rate, true)
	if d := q.throttle("bob", rate, true); d != 0 {
		t.Fatalf("bob throttled by %v after alice exhausted her quota, want 0", d)
	}
}

func TestQuotaProduceFetchIndependent(t *testing.T) {
	const rate = 1000
	clock := newFakeClock()
	q := newTestQuotaManager(quotaConfig{ProduceBytesPerSec: rate, FetchBytesPerSec: rate}, clock)

	// Exhausting the produce bucket leaves the fetch bucket untouched.
	q.throttle("alice", rate, true)
	q.throttle("alice", rate, true)
	if d := q.throttle("alice", rate, false); d != 0 {
		t.Fatalf("fetch throttled by %v after only produce was exhausted, want 0", d)
	}
}

func TestQuotaPruneIdleBuckets(t *testing.T) {
	const rate = 1000
	clock := newFakeClock()
	q := newTestQuotaManager(quotaConfig{ProduceBytesPerSec: rate}, clock)

	// Create idle's bucket and leave a deficit in active's.
	q.throttle("idle", rate, true)
	q.throttle("active", rate, true)
	q.throttle("active", rate, true) // active now owes ~1s

	// Keep active alive past the idle horizon while idle never returns.
	// Advances are spread out so each prune sweep sees active recently used.
	for i := 0; i < 4; i++ {
		clock.Advance(3 * time.Minute)
		q.throttle("active", 1, true)
	}
	// 12 minutes have passed: idle (untouched) is past the 10-minute horizon
	// and a prune sweep has run.
	q.mu.Lock()
	_, idleExists := q.produce["idle"]
	_, activeExists := q.produce["active"]
	q.mu.Unlock()
	if idleExists {
		t.Fatal("idle bucket not pruned after exceeding the idle horizon")
	}
	if !activeExists {
		t.Fatal("active bucket was pruned despite recent use")
	}

	// The active bucket survived pruning with correct state: it has long
	// since refilled to its cap minus the last 1-byte keepalive, so almost a
	// full burst passes untouched.
	if d := q.throttle("active", rate-1, true); d != 0 {
		t.Fatalf("active bucket broken after pruning: throttled by %v, want 0", d)
	}

	// A pruned principal simply restarts with a fresh full burst.
	if d := q.throttle("idle", rate, true); d != 0 {
		t.Fatalf("re-created bucket throttled by %v, want 0", d)
	}
}
