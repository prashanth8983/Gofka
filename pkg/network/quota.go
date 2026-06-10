// Per-client byte-rate quotas for produce and fetch traffic.
//
// Each principal (authenticated username, or remote IP when unauthenticated)
// gets one token bucket per direction. Buckets refill continuously at the
// configured rate and hold at most one second of rate ("burst"). When a
// request overdraws its bucket, throttle returns the delay the server must
// sleep before writing the response; the bucket never goes more negative
// than one burst, so a single oversized request is throttled by at most one
// second per call rather than starving the principal indefinitely.
package network

import (
	"sync"
	"time"
)

// quotaPruneIdle is how long a bucket may sit unused before it is pruned.
const quotaPruneIdle = 10 * time.Minute

// quotaPruneInterval is the minimum time between lazy prune sweeps.
const quotaPruneInterval = time.Minute

// quotaConfig holds the per-principal byte rates. Zero means unlimited.
type quotaConfig struct {
	ProduceBytesPerSec int64
	FetchBytesPerSec   int64
}

// quotaBucket is one principal's token bucket for one direction.
type quotaBucket struct {
	tokens float64   // may be negative down to -burst
	last   time.Time // last refill instant
}

// quotaManager applies token-bucket throttling per principal. It is safe for
// concurrent use.
type quotaManager struct {
	config quotaConfig

	// now is the clock; tests inject a fake.
	now func() time.Time

	mu        sync.Mutex
	produce   map[string]*quotaBucket
	fetch     map[string]*quotaBucket
	lastPrune time.Time
}

// newQuotaManager builds a quota manager for the given rates (0 = unlimited).
func newQuotaManager(cfg quotaConfig) *quotaManager {
	return &quotaManager{
		config:  cfg,
		now:     time.Now,
		produce: make(map[string]*quotaBucket),
		fetch:   make(map[string]*quotaBucket),
	}
}

// throttle records that principal transferred bytes in the given direction
// and returns how long the caller must delay before responding. Zero means
// no throttling (including when the direction's rate is unlimited).
func (q *quotaManager) throttle(principal string, bytes int64, produce bool) time.Duration {
	rate := q.config.FetchBytesPerSec
	if produce {
		rate = q.config.ProduceBytesPerSec
	}
	if rate <= 0 || bytes <= 0 {
		return 0
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	now := q.now()
	q.maybePruneLocked(now)

	buckets := q.fetch
	if produce {
		buckets = q.produce
	}
	burst := float64(rate) // one second of rate

	b := buckets[principal]
	if b == nil {
		// New principals start with a full burst.
		b = &quotaBucket{tokens: burst, last: now}
		buckets[principal] = b
	} else {
		if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
			b.tokens += elapsed * float64(rate)
			if b.tokens > burst {
				b.tokens = burst
			}
		}
		b.last = now
	}

	b.tokens -= float64(bytes)
	// Never owe more than one burst, so the maximum delay per call is 1s.
	if b.tokens < -burst {
		b.tokens = -burst
	}
	if b.tokens >= 0 {
		return 0
	}
	return time.Duration(-b.tokens / float64(rate) * float64(time.Second))
}

// maybePruneLocked lazily drops buckets idle longer than quotaPruneIdle, at
// most once per quotaPruneInterval. Caller must hold q.mu.
func (q *quotaManager) maybePruneLocked(now time.Time) {
	if q.lastPrune.IsZero() {
		q.lastPrune = now
		return
	}
	if now.Sub(q.lastPrune) < quotaPruneInterval {
		return
	}
	q.lastPrune = now
	for _, buckets := range []map[string]*quotaBucket{q.produce, q.fetch} {
		for principal, b := range buckets {
			if now.Sub(b.last) > quotaPruneIdle {
				delete(buckets, principal)
			}
		}
	}
}
