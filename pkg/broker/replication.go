package broker

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	logpkg "github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/metrics"
)

// ErrFencedEpoch is returned to replication requests carrying a stale leader
// epoch. The string is matched by followers to trigger a metadata refresh.
const errFencedEpoch = "fenced: stale leader epoch"

const (
	// leaderMaxFetchWait caps how long the leader holds a long-poll replica
	// fetch open server-side, whatever the follower asked for.
	leaderMaxFetchWait = time.Second
	// followerFetchMaxWaitMs is the long-poll budget a follower sends with
	// every fetch (Kafka: replica.fetch.wait.max.ms, default 500).
	followerFetchMaxWaitMs = 500
	// fetcherBackoffMin/Max bound the follower fetcher's exponential backoff
	// after a failed fetch round.
	fetcherBackoffMin = 100 * time.Millisecond
	fetcherBackoffMax = time.Second
)

// ReplicaManager manages partition replication for this broker: leader-side
// progress tracking (per-replica LEO, ISR, high-watermark) and follower-side
// fetching from partition leaders.
type ReplicaManager struct {
	mu     sync.RWMutex
	broker *Broker
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	leaders   map[string]*leaderPartition
	followers map[string]*followerPartition

	// fetcherCount tracks live follower-fetcher goroutines (tests use it to
	// assert lifecycle correctness).
	fetcherCount int64

	brokerClient *BrokerClient

	// hwCheckpoint persists each partition's high-watermark across restarts
	// so committed visibility does not regress (see hw_checkpoint.go).
	hwCheckpoint *hwCheckpoint

	// replicaLagTime is how long a replica may go without being fully caught
	// up before it is removed from the ISR (Kafka: replica.lag.time.max.ms).
	replicaLagTime time.Duration
	fetchMaxBytes  int64
}

// replicaProgress is the leader's view of one follower.
type replicaProgress struct {
	brokerID     string
	leo          int64 // next offset the follower will fetch == its log end offset
	lastFetch    time.Time
	lastCaughtUp time.Time
	inSync       bool
}

// hwWaiter blocks a producer with acks=all until hw > offset (or timeout).
type hwWaiter struct {
	offset int64
	ch     chan struct{}
}

// leaderPartition is replication state for a partition this broker leads.
type leaderPartition struct {
	mu        sync.Mutex
	topic     string
	partition int32
	epoch     int32
	replicas  map[string]*replicaProgress // followers only, keyed by broker ID
	hw        int64
	waiters   []hwWaiter
	// dataCh is the long-poll data-arrival broadcast: it is closed and
	// replaced on every leader append ("broadcast by channel swap"), so a
	// blocked ReplicaFetch can select on the channel it captured BEFORE
	// re-checking the LEO and never miss a wakeup.
	dataCh chan struct{}
}

// followerPartition is replication state for a partition this broker follows.
type followerPartition struct {
	mu         sync.Mutex
	topic      string
	partition  int32
	epoch      int32
	leaderID   string
	leaderAddr string // gRPC address of the leader
	hw         int64
	// truncated is true once the KIP-101 divergence check has run against the
	// current leader/epoch; it is reset whenever the epoch or leader changes
	// (or a fetch is fenced) so the check runs once per transition, not on
	// every fetch tick.
	truncated bool

	// stop ends this partition's fetcher goroutine; closed exactly once
	// (guarded by stopping) when the partition is removed or role-flipped.
	stop     chan struct{}
	stopping bool
	// fetcherRunning is true while a fetcher goroutine owns this partition;
	// the safety-net pass respawns fetchers that died.
	fetcherRunning bool
}

// requestStop closes fp.stop exactly once.
func (fp *followerPartition) requestStop() {
	fp.mu.Lock()
	if !fp.stopping {
		fp.stopping = true
		close(fp.stop)
	}
	fp.mu.Unlock()
}

// NewReplicaManager creates a new ReplicaManager. broker.clientTLS must
// already be set (NewBrokerWithConfig loads it before constructing the
// ReplicaManager) so the embedded BrokerClient secures inter-broker calls
// when the cluster runs with TLS.
func NewReplicaManager(broker *Broker) *ReplicaManager {
	ctx, cancel := context.WithCancel(context.Background())
	return &ReplicaManager{
		broker:         broker,
		ctx:            ctx,
		cancel:         cancel,
		leaders:        make(map[string]*leaderPartition),
		followers:      make(map[string]*followerPartition),
		brokerClient:   NewBrokerClient(broker.clientTLS),
		hwCheckpoint:   loadHWCheckpoint(filepath.Join(broker.logDir, hwCheckpointFilename)),
		replicaLagTime: 10 * time.Second,
		fetchMaxBytes:  1024 * 1024,
	}
}

// Start launches the reconcile, fetcher safety-net, ISR maintenance, and
// HW-checkpoint flush loops. Follower fetching itself runs in one long-poll
// goroutine per followed partition (spawned by Reconcile); the slow
// ensureFetchers pass only respawns fetchers that died.
func (rm *ReplicaManager) Start() error {
	rm.wg.Add(4)
	go rm.loop(time.Second, rm.Reconcile)
	go rm.loop(5*time.Second, rm.ensureFetchers)
	go rm.loop(2*time.Second, rm.maintainISR)
	go rm.loop(3*time.Second, rm.flushHWCheckpoint)
	return nil
}

// Stop stops all background loops and releases any blocked producers.
func (rm *ReplicaManager) Stop() error {
	rm.cancel()
	rm.wg.Wait()

	rm.mu.Lock()
	for _, lp := range rm.leaders {
		lp.mu.Lock()
		for _, w := range lp.waiters {
			close(w.ch)
		}
		lp.waiters = nil
		lp.mu.Unlock()
	}
	rm.mu.Unlock()

	// Final HW checkpoint flush so a clean shutdown loses nothing.
	rm.flushHWCheckpoint()

	if rm.brokerClient != nil {
		rm.brokerClient.Close()
	}
	return nil
}

func (rm *ReplicaManager) loop(interval time.Duration, fn func()) {
	defer rm.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-rm.ctx.Done():
			return
		case <-ticker.C:
			fn()
		}
	}
}

func partitionKey(topic string, partition int32) string {
	return fmt.Sprintf("%s-%d", topic, partition)
}

// Reconcile aligns this broker's replication roles with cluster metadata:
// it promotes/demotes leader state and adds/removes follower state as
// partition assignments and leadership change.
func (rm *ReplicaManager) Reconcile() {
	nodeID := rm.broker.nodeID
	store := rm.broker.metadataStore

	type role struct {
		p        *partitionView
		isLeader bool
	}
	desired := make(map[string]role)

	for _, topic := range store.GetTopics() {
		for _, p := range store.GetPartitions(topic.Name) {
			hosted := false
			for _, r := range p.Replicas {
				if r == nodeID {
					hosted = true
					break
				}
			}
			if !hosted {
				continue
			}
			leaderAddr := ""
			if b, ok := store.GetBroker(p.Leader); ok {
				leaderAddr = grpcAddrForBroker(b.Addr)
			}
			desired[partitionKey(p.TopicName, p.ID)] = role{
				p: &partitionView{
					topic:      p.TopicName,
					partition:  p.ID,
					leader:     p.Leader,
					epoch:      p.LeaderEpoch,
					replicas:   append([]string(nil), p.Replicas...),
					isr:        append([]string(nil), p.ISR...),
					leaderAddr: leaderAddr,
				},
				isLeader: p.Leader == nodeID,
			}
		}
	}

	rm.mu.Lock()
	defer rm.mu.Unlock()

	// Drop state for partitions we no longer host.
	for key := range rm.leaders {
		if r, ok := desired[key]; !ok || !r.isLeader {
			lp := rm.leaders[key]
			lp.mu.Lock()
			for _, w := range lp.waiters {
				close(w.ch)
			}
			lp.waiters = nil
			lp.mu.Unlock()
			delete(rm.leaders, key)
		}
	}
	for key := range rm.followers {
		if r, ok := desired[key]; !ok || r.isLeader {
			rm.followers[key].requestStop()
			delete(rm.followers, key)
		}
	}

	for key, r := range desired {
		if r.isLeader {
			rm.reconcileLeaderLocked(key, r.p)
		} else {
			rm.reconcileFollowerLocked(key, r.p)
		}
	}
}

// partitionView is a snapshot of one partition's metadata used by Reconcile.
type partitionView struct {
	topic      string
	partition  int32
	leader     string
	epoch      int32
	replicas   []string
	isr        []string
	leaderAddr string
}

func (rm *ReplicaManager) reconcileLeaderLocked(key string, p *partitionView) {
	lp, exists := rm.leaders[key]

	// Detect a leadership transition: either we just became leader for this
	// partition, or we stayed leader but the epoch was bumped.
	epochChanged := !exists
	if exists {
		lp.mu.Lock()
		epochChanged = p.epoch > lp.epoch
		lp.mu.Unlock()
	}

	if !exists {
		// Becoming leader. Start the HW at the best known committed point:
		// the HW we tracked as a follower if we were one, otherwise our LEO
		// (single-replica case) — it will only advance as the ISR confirms.
		var initialHW int64
		if fp, wasFollower := rm.followers[key]; wasFollower {
			fp.mu.Lock()
			initialHW = fp.hw
			fp.mu.Unlock()
			fp.requestStop()
			delete(rm.followers, key)
		} else if log := rm.broker.getLog(p.topic, p.partition); log != nil {
			initialHW = log.GetLogEndOffset()
		}
		// A HW checkpointed by a previous run is the floor (capped at the
		// local LEO): committed visibility must not regress across restarts.
		if ck, ok := rm.restoredHW(p.topic, p.partition); ok && ck > initialHW {
			initialHW = ck
		}

		lp = &leaderPartition{
			topic:     p.topic,
			partition: p.partition,
			epoch:     p.epoch,
			replicas:  make(map[string]*replicaProgress),
			hw:        initialHW,
			dataCh:    make(chan struct{}),
		}
		rm.leaders[key] = lp
		logger.Info("Became partition leader",
			zap.String("topic", p.topic),
			zap.Int32("partition", p.partition),
			zap.Int32("epoch", p.epoch))
	}

	if epochChanged {
		// KIP-101: persist where this leader epoch starts in the log so
		// followers can truncate divergent records precisely after failovers.
		// RecordEpochStart is monotonic, so re-recording an already-known
		// epoch (e.g. after a restart) is a no-op.
		if log, err := rm.broker.getOrCreateLogForPartition(p.topic, p.partition); err == nil {
			if err := log.RecordEpochStart(p.epoch, log.GetLogEndOffset()); err != nil {
				logger.Warn("Failed to record leader epoch start",
					zap.String("topic", p.topic),
					zap.Int32("partition", p.partition),
					zap.Int32("epoch", p.epoch),
					zap.Error(err))
			}
		}
	}

	lp.mu.Lock()
	lp.epoch = p.epoch
	// Sync the follower set with assigned replicas.
	want := make(map[string]bool)
	for _, r := range p.replicas {
		if r != rm.broker.nodeID {
			want[r] = true
		}
	}
	for id := range lp.replicas {
		if !want[id] {
			delete(lp.replicas, id)
		}
	}
	inISR := make(map[string]bool, len(p.isr))
	for _, id := range p.isr {
		inISR[id] = true
	}
	now := time.Now()
	for id := range want {
		if _, ok := lp.replicas[id]; !ok {
			// A replica the metadata still lists as in-sync starts in the
			// ISR with unknown progress: it constrains the HW until it
			// either fetches or falls out via the lag timeout.
			lp.replicas[id] = &replicaProgress{
				brokerID:     id,
				leo:          -1, // unknown until first fetch
				lastFetch:    now,
				lastCaughtUp: now,
				inSync:       inISR[id],
			}
		}
	}
	lp.mu.Unlock()

	// With no followers the HW is simply the LEO.
	rm.advanceHighWatermark(lp)
}

func (rm *ReplicaManager) reconcileFollowerLocked(key string, p *partitionView) {
	fp, exists := rm.followers[key]
	if !exists {
		fp = &followerPartition{
			topic:     p.topic,
			partition: p.partition,
			stop:      make(chan struct{}),
		}
		rm.followers[key] = fp
		// Make sure the local log exists so fetched records have a home.
		_, _ = rm.broker.getOrCreateLogForPartition(p.topic, p.partition)
		// Seed the follower HW from the checkpoint (capped at the local LEO).
		if ck, ok := rm.restoredHW(p.topic, p.partition); ok {
			fp.hw = ck
		}
		logger.Info("Became partition follower",
			zap.String("topic", p.topic),
			zap.Int32("partition", p.partition),
			zap.String("leader", p.leader),
			zap.Int32("epoch", p.epoch))
	}
	fp.mu.Lock()
	if fp.epoch != p.epoch || fp.leaderAddr != p.leaderAddr {
		// New epoch or new leader: re-run the KIP-101 divergence check before
		// the next fetch appends anything.
		fp.truncated = false
	}
	fp.epoch = p.epoch
	fp.leaderID = p.leader
	fp.leaderAddr = p.leaderAddr
	fp.mu.Unlock()

	rm.startFetcher(fp)
}

// grpcAddrForBroker converts a broker client address (host:port) to its gRPC
// address (host:port+1000), matching the convention in startGRPCServer.
func grpcAddrForBroker(brokerAddr string) string {
	host, port, ok := splitHostPort(brokerAddr)
	if !ok {
		return ""
	}
	if host == "" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("%s:%d", host, port+1000)
}

func splitHostPort(addr string) (string, int, bool) {
	idx := strings.LastIndex(addr, ":")
	if idx < 0 {
		return "", 0, false
	}
	var port int
	if _, err := fmt.Sscanf(addr[idx+1:], "%d", &port); err != nil {
		return "", 0, false
	}
	return addr[:idx], port, true
}

// ---------------------------------------------------------------------------
// Leader side
// ---------------------------------------------------------------------------

// HandleReplicaFetch serves a follower's fetch: it validates the epoch,
// records the follower's progress (its fetch offset IS its log end offset),
// recomputes the high-watermark, and returns records from the local log.
//
// Long poll: when the follower is exactly caught up (fetchOffset == LEO) and
// the request carries MaxWaitMs > 0, the leader holds the fetch open until
// new data is appended or the wait (capped at leaderMaxFetchWait) elapses,
// then re-runs the full fetch logic. The first pass ALWAYS runs to
// completion before blocking — recording fetchOffset==LEO is what marks the
// follower caught up and advances the HW for acks=all producers.
func (rm *ReplicaManager) HandleReplicaFetch(req *gofkav1.ReplicaFetchRequest) *gofkav1.ReplicaFetchResponse {
	maxWait := time.Duration(req.MaxWaitMs) * time.Millisecond
	if maxWait > leaderMaxFetchWait {
		maxWait = leaderMaxFetchWait
	}
	var deadline time.Time
	if maxWait > 0 {
		deadline = time.Now().Add(maxWait)
	}

	for {
		resp, dataCh := rm.replicaFetchOnce(req)
		if dataCh == nil || maxWait <= 0 {
			return resp
		}
		// Caught up and the follower asked us to wait: block until new data
		// arrives (dataCh, captured BEFORE the LEO check, is closed on every
		// leader append) or the wait budget runs out. No locks are held here.
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return resp
		}
		timer := time.NewTimer(remaining)
		select {
		case <-dataCh:
			timer.Stop()
			// New data (or a wakeup race) — re-run the full fetch logic.
		case <-timer.C:
			return resp
		case <-rm.ctx.Done():
			timer.Stop()
			return resp
		}
	}
}

// replicaFetchOnce performs one non-blocking pass of the replica fetch logic.
// When the follower is exactly caught up (fetchOffset == LEO) it returns the
// empty response together with the partition's data-arrival channel captured
// before the LEO was read, so the caller can block on it without missing an
// append that races this pass. In every other case the returned channel is
// nil and the response is final.
func (rm *ReplicaManager) replicaFetchOnce(req *gofkav1.ReplicaFetchRequest) (*gofkav1.ReplicaFetchResponse, chan struct{}) {
	key := partitionKey(req.Topic, req.Partition)

	rm.mu.RLock()
	lp, isLeader := rm.leaders[key]
	rm.mu.RUnlock()

	resp := &gofkav1.ReplicaFetchResponse{Topic: req.Topic, Partition: req.Partition}

	if !isLeader {
		resp.Error = fmt.Sprintf("not leader for %s-%d", req.Topic, req.Partition)
		return resp, nil
	}

	// Capture the data-arrival channel BEFORE reading the LEO: an append that
	// lands after the LEO read closes this exact channel, so blocking on it
	// cannot miss the wakeup.
	lp.mu.Lock()
	epoch := lp.epoch
	dataCh := lp.dataCh
	lp.mu.Unlock()
	resp.LeaderEpoch = epoch

	if req.LeaderEpoch != epoch {
		// Stale follower (or stale us — either way the follower must refresh
		// metadata before we accept its fetches into ISR accounting).
		resp.Error = errFencedEpoch
		return resp, nil
	}

	log := rm.broker.getLog(req.Topic, req.Partition)
	if log == nil {
		resp.Error = fmt.Sprintf("log not found for %s-%d", req.Topic, req.Partition)
		return resp, nil
	}
	leo := log.GetLogEndOffset()
	resp.LogEndOffset = leo

	// Record follower progress.
	now := time.Now()
	lp.mu.Lock()
	if prog, ok := lp.replicas[req.ReplicaId]; ok {
		prog.leo = req.FetchOffset
		prog.lastFetch = now
		if req.FetchOffset >= leo {
			prog.lastCaughtUp = now
			prog.inSync = true
		}
	}
	lp.mu.Unlock()

	rm.advanceHighWatermark(lp)

	lp.mu.Lock()
	resp.HighWatermark = lp.hw
	lp.mu.Unlock()

	if req.FetchOffset == leo {
		return resp, dataCh // caught up — nothing to send; long-pollable
	}
	if req.FetchOffset > leo {
		// Follower is AHEAD of us (divergence): return immediately so it can
		// truncate — never hold a divergent follower in a long poll.
		return resp, nil
	}

	maxBytes := req.MaxBytes
	if maxBytes <= 0 {
		maxBytes = rm.fetchMaxBytes
	}
	// Records travel between brokers as whole envelopes; the embedded offset
	// is authoritative (compaction can leave holes).
	envelopes, _, err := log.ReadBatch(req.FetchOffset, maxBytes)
	if err != nil {
		resp.Error = fmt.Sprintf("failed to read batch: %v", err)
		return resp, nil
	}
	records := make([]*gofkav1.LogRecord, 0, len(envelopes))
	for _, env := range envelopes {
		recOffset, _, _, derr := logpkg.DecodeRecord(env)
		if derr != nil {
			resp.Error = fmt.Sprintf("corrupt record at or after offset %d: %v", req.FetchOffset, derr)
			return resp, nil
		}
		records = append(records, &gofkav1.LogRecord{
			Offset: recOffset,
			Value:  env,
		})
	}
	resp.Records = records
	return resp, nil
}

// OnLeaderAppend must be called after the leader appends to a partition log;
// it advances the HW (relevant for single-replica partitions) and lets
// blocked acks=all producers re-check.
func (rm *ReplicaManager) OnLeaderAppend(topic string, partition int32) {
	key := partitionKey(topic, partition)
	rm.mu.RLock()
	lp, ok := rm.leaders[key]
	rm.mu.RUnlock()
	if ok {
		// Broadcast data arrival to long-polling replica fetches: close the
		// current channel and install a fresh one (channel-swap broadcast).
		lp.mu.Lock()
		close(lp.dataCh)
		lp.dataCh = make(chan struct{})
		lp.mu.Unlock()

		rm.advanceHighWatermark(lp)
	}
}

// advanceHighWatermark recomputes hw = min(LEO of leader, LEO of every
// in-sync follower) and wakes any waiters whose offset is now committed.
// The HW never moves backwards.
func (rm *ReplicaManager) advanceHighWatermark(lp *leaderPartition) {
	log := rm.broker.getLog(lp.topic, lp.partition)
	if log == nil {
		return
	}
	leo := log.GetLogEndOffset()

	lp.mu.Lock()
	newHW := leo
	for _, prog := range lp.replicas {
		if !prog.inSync {
			continue
		}
		if prog.leo < 0 {
			// In-sync replica with unknown progress: the HW may not
			// advance until it reports in (or drops out of the ISR).
			newHW = lp.hw
			break
		}
		if prog.leo < newHW {
			newHW = prog.leo
		}
	}
	if newHW > lp.hw {
		lp.hw = newHW
	}
	hw := lp.hw

	// Wake satisfied waiters.
	remaining := lp.waiters[:0]
	for _, w := range lp.waiters {
		if hw > w.offset {
			close(w.ch)
		} else {
			remaining = append(remaining, w)
		}
	}
	lp.waiters = remaining
	lp.mu.Unlock()

	rm.hwCheckpoint.set(partitionKey(lp.topic, lp.partition), hw)
}

// maintainISR demotes replicas that have not been caught up within
// replicaLagTime and re-advances the HW (shrinking the ISR can unblock
// waiters, since the slow replica no longer holds the minimum).
func (rm *ReplicaManager) maintainISR() {
	rm.mu.RLock()
	leaders := make([]*leaderPartition, 0, len(rm.leaders))
	for _, lp := range rm.leaders {
		leaders = append(leaders, lp)
	}
	rm.mu.RUnlock()

	now := time.Now()
	for _, lp := range leaders {
		lp.mu.Lock()
		changed := false
		for _, prog := range lp.replicas {
			wasInSync := prog.inSync
			prog.inSync = now.Sub(prog.lastCaughtUp) <= rm.replicaLagTime
			if wasInSync != prog.inSync {
				changed = true
				if !prog.inSync {
					logger.Warn("Replica fell out of ISR",
						zap.String("topic", lp.topic),
						zap.Int32("partition", lp.partition),
						zap.String("replica", prog.brokerID))
				}
			}
		}
		lp.mu.Unlock()
		if changed {
			rm.advanceHighWatermark(lp)
		}
		rm.updateReplicationMetrics(lp)
	}
}

func (rm *ReplicaManager) updateReplicationMetrics(lp *leaderPartition) {
	lp.mu.Lock()
	total := len(lp.replicas) + 1
	inSync := 1
	for _, prog := range lp.replicas {
		if prog.inSync {
			inSync++
		}
	}
	topic, partition := lp.topic, lp.partition
	lp.mu.Unlock()

	under := 0.0
	if inSync < total {
		under = 1.0
	}
	metrics.UnderReplicatedPartitions.WithLabelValues(topic, fmt.Sprintf("%d", partition)).Set(under)
}

// WaitForOffset blocks until the high-watermark passes offset (the record at
// offset is replicated to the full ISR) or the timeout elapses.
func (rm *ReplicaManager) WaitForOffset(topic string, partition int32, offset int64, timeout time.Duration) error {
	key := partitionKey(topic, partition)
	rm.mu.RLock()
	lp, ok := rm.leaders[key]
	rm.mu.RUnlock()
	if !ok {
		return fmt.Errorf("not leader for %s-%d", topic, partition)
	}

	lp.mu.Lock()
	if lp.hw > offset {
		lp.mu.Unlock()
		return nil
	}
	w := hwWaiter{offset: offset, ch: make(chan struct{})}
	lp.waiters = append(lp.waiters, w)
	lp.mu.Unlock()

	select {
	case <-w.ch:
		// Closed either because the offset committed or the manager stopped;
		// distinguish by re-checking the HW.
		lp.mu.Lock()
		committed := lp.hw > offset
		lp.mu.Unlock()
		if !committed {
			return fmt.Errorf("replication aborted for %s-%d", topic, partition)
		}
		return nil
	case <-time.After(timeout):
		// Best-effort removal of the waiter.
		lp.mu.Lock()
		for i := range lp.waiters {
			if lp.waiters[i].ch == w.ch {
				lp.waiters = append(lp.waiters[:i], lp.waiters[i+1:]...)
				break
			}
		}
		lp.mu.Unlock()
		return fmt.Errorf("timed out waiting for ISR replication of %s-%d offset %d", topic, partition, offset)
	}
}

// GetISR returns the broker IDs currently in sync for a partition this
// broker leads (always including the leader itself). Returns nil if this
// broker is not the leader.
func (rm *ReplicaManager) GetISR(topic string, partition int32) []string {
	key := partitionKey(topic, partition)
	rm.mu.RLock()
	lp, ok := rm.leaders[key]
	rm.mu.RUnlock()
	if !ok {
		return nil
	}

	lp.mu.Lock()
	defer lp.mu.Unlock()
	isr := []string{rm.broker.nodeID}
	for id, prog := range lp.replicas {
		if prog.inSync {
			isr = append(isr, id)
		}
	}
	sort.Strings(isr)
	return isr
}

// IsLeader reports whether this broker currently leads the partition.
func (rm *ReplicaManager) IsLeader(topic string, partition int32) bool {
	rm.mu.RLock()
	defer rm.mu.RUnlock()
	_, ok := rm.leaders[partitionKey(topic, partition)]
	return ok
}

// GetHighWatermark returns the highest committed offset boundary known
// locally for the partition: the true HW on the leader, the last HW learned
// from the leader on a follower, and the LEO for unreplicated local logs.
func (rm *ReplicaManager) GetHighWatermark(topic string, partition int32) int64 {
	key := partitionKey(topic, partition)

	rm.mu.RLock()
	lp, isLeader := rm.leaders[key]
	fp, isFollower := rm.followers[key]
	rm.mu.RUnlock()

	if isLeader {
		lp.mu.Lock()
		defer lp.mu.Unlock()
		return lp.hw
	}
	if isFollower {
		fp.mu.Lock()
		defer fp.mu.Unlock()
		return fp.hw
	}
	// No replication state (standalone partition, or just restarted before
	// Reconcile rebuilt roles). A HW checkpointed by a previous run is the
	// committed floor, capped at the local LEO; without one everything local
	// is considered committed.
	if hw, ok := rm.restoredHW(topic, partition); ok {
		return hw
	}
	if log := rm.broker.getLog(topic, partition); log != nil {
		return log.GetLogEndOffset()
	}
	return 0
}

// LeaderStatuses snapshots every led partition's replication state for the
// controller heartbeat.
func (rm *ReplicaManager) LeaderStatuses() []*gofkav1.PartitionStatus {
	rm.mu.RLock()
	leaders := make([]*leaderPartition, 0, len(rm.leaders))
	for _, lp := range rm.leaders {
		leaders = append(leaders, lp)
	}
	rm.mu.RUnlock()

	statuses := make([]*gofkav1.PartitionStatus, 0, len(leaders))
	for _, lp := range leaders {
		var leo int64
		if log := rm.broker.getLog(lp.topic, lp.partition); log != nil {
			leo = log.GetLogEndOffset()
		}
		isr := rm.GetISR(lp.topic, lp.partition)
		lp.mu.Lock()
		statuses = append(statuses, &gofkav1.PartitionStatus{
			Topic:         lp.topic,
			Partition:     lp.partition,
			LeaderEpoch:   lp.epoch,
			LogEndOffset:  leo,
			HighWatermark: lp.hw,
			Isr:           isr,
		})
		lp.mu.Unlock()
	}
	return statuses
}

// ---------------------------------------------------------------------------
// Follower side
// ---------------------------------------------------------------------------

// startFetcher spawns the long-poll fetcher goroutine for a followed
// partition if one is not already running (and the partition has not been
// stopped). Safe to call repeatedly; Reconcile calls it on every pass and
// ensureFetchers uses it as the safety net for fetchers that died.
func (rm *ReplicaManager) startFetcher(fp *followerPartition) {
	fp.mu.Lock()
	if fp.fetcherRunning || fp.stopping {
		fp.mu.Unlock()
		return
	}
	fp.fetcherRunning = true
	fp.mu.Unlock()

	atomic.AddInt64(&rm.fetcherCount, 1)
	rm.wg.Add(1)
	go rm.followerFetchLoop(fp)
}

// ensureFetchers is the slow safety-net pass: it respawns the fetcher for
// any followed partition whose goroutine died.
func (rm *ReplicaManager) ensureFetchers() {
	rm.mu.RLock()
	followers := make([]*followerPartition, 0, len(rm.followers))
	for _, fp := range rm.followers {
		followers = append(followers, fp)
	}
	rm.mu.RUnlock()

	for _, fp := range followers {
		rm.startFetcher(fp)
	}
}

// activeFetchers reports the number of live follower-fetcher goroutines.
func (rm *ReplicaManager) activeFetchers() int64 {
	return atomic.LoadInt64(&rm.fetcherCount)
}

// followerFetchLoop continuously long-polls the leader for one followed
// partition. The leader holds each fetch open (up to followerFetchMaxWaitMs)
// until data arrives, so this loop spins on RPCs paced by the long poll, not
// by a ticker: data is replicated within a network round trip of the leader
// append. Failed rounds back off exponentially (100ms → 1s). The loop exits
// when the partition is removed/role-flipped (fp.stop) or the manager stops.
func (rm *ReplicaManager) followerFetchLoop(fp *followerPartition) {
	defer rm.wg.Done()
	defer func() {
		fp.mu.Lock()
		fp.fetcherRunning = false
		fp.mu.Unlock()
		atomic.AddInt64(&rm.fetcherCount, -1)
	}()

	backoff := fetcherBackoffMin
	for {
		select {
		case <-rm.ctx.Done():
			return
		case <-fp.stop:
			return
		default:
		}

		if rm.fetchOnce(fp) {
			backoff = fetcherBackoffMin
			continue // data or a clean empty long poll — fetch again at once
		}

		// Fetch round failed: back off before retrying.
		timer := time.NewTimer(backoff)
		select {
		case <-rm.ctx.Done():
			timer.Stop()
			return
		case <-fp.stop:
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff *= 2
		if backoff > fetcherBackoffMax {
			backoff = fetcherBackoffMax
		}
	}
}

// fetchOnce performs one fetch round for a followed partition: it reconciles
// divergence with the leader (KIP-101 epoch check on the first fetch under a
// new epoch/leader), asks the leader for records after our LEO (long-polling
// up to followerFetchMaxWaitMs when caught up), and appends what it gets.
// It reports whether the round succeeded; a false return asks the caller to
// back off before retrying.
func (rm *ReplicaManager) fetchOnce(fp *followerPartition) bool {
	fp.mu.Lock()
	leaderAddr := fp.leaderAddr
	epoch := fp.epoch
	topic, partition := fp.topic, fp.partition
	needTruncationCheck := !fp.truncated
	fp.mu.Unlock()

	if leaderAddr == "" {
		return false // leader unknown — wait for Reconcile to fill it in
	}

	log, err := rm.broker.getOrCreateLogForPartition(topic, partition)
	if err != nil {
		return false
	}

	// KIP-101 precise truncation: before fetching any data under a new
	// epoch/leader, ask the leader where our last known epoch ends and drop
	// anything we hold past that point.
	if needTruncationCheck {
		if !rm.runEpochTruncationCheck(fp, log, leaderAddr) {
			return false // leader unreachable or not ready — back off and retry
		}
	}

	fetchOffset := log.GetLogEndOffset()

	resp, err := rm.brokerClient.FetchFromLeaderLongPoll(
		rm.ctx, leaderAddr, topic, partition, fetchOffset, rm.fetchMaxBytes,
		rm.broker.nodeID, epoch, followerFetchMaxWaitMs,
	)
	if err != nil {
		logger.Debug("Replica fetch failed",
			zap.String("leader", leaderAddr),
			zap.String("topic", topic),
			zap.Int32("partition", partition),
			zap.Error(err))
		return false
	}

	if resp.Error != "" {
		if resp.Error == errFencedEpoch {
			// Our metadata is stale — force a reconcile so we pick up the new
			// epoch (or new leader), and re-run the divergence check before
			// the next append.
			fp.mu.Lock()
			fp.truncated = false
			fp.mu.Unlock()
			rm.Reconcile()
		}
		return false
	}

	// Fallback divergence reconciliation (logs without epoch history): if we
	// have records the leader does not, they were never committed (the old
	// leader that accepted them lost leadership before replicating).
	// Truncate to the leader's LEO.
	if fetchOffset > resp.LogEndOffset {
		logger.Warn("Truncating divergent log to leader LEO",
			zap.String("topic", topic),
			zap.Int32("partition", partition),
			zap.Int64("local_leo", fetchOffset),
			zap.Int64("leader_leo", resp.LogEndOffset),
			zap.Int64("records_discarded", fetchOffset-resp.LogEndOffset))
		if err := log.TruncateTo(resp.LogEndOffset); err != nil {
			logger.Error("Failed to truncate divergent log", zap.Error(err))
			return false
		}
		log.TruncateEpochsFrom(resp.LogEndOffset)
	}

	// Follower-side epoch tracking: the first records replicated under a new
	// leader epoch mark that epoch's start offset from our perspective. This
	// keeps the follower's epoch history usable for chained failovers (the
	// divergence check above already ran, so our LEO is a sound start).
	if len(resp.Records) > 0 {
		entries := log.EpochEntries()
		if len(entries) == 0 || entries[len(entries)-1].Epoch < resp.LeaderEpoch {
			if err := log.RecordEpochStart(resp.LeaderEpoch, log.GetLogEndOffset()); err != nil {
				logger.Warn("Failed to record follower epoch start",
					zap.String("topic", topic),
					zap.Int32("partition", partition),
					zap.Int32("epoch", resp.LeaderEpoch),
					zap.Error(err))
			}
		}
	}

	for _, record := range resp.Records {
		// Records arrive as whole envelopes carrying their leader-assigned
		// offset; AppendEnvelope validates contiguity against our LEO.
		if record.Offset < log.GetLogEndOffset() {
			continue // already have it
		}
		if _, err := log.AppendEnvelope(record.Value); err != nil {
			logger.Error("Failed to append replicated record",
				zap.String("topic", topic),
				zap.Int32("partition", partition),
				zap.Int64("offset", record.Offset),
				zap.Error(err))
			return false
		}
	}

	// The follower's HW is bounded by what it actually has locally.
	newLEO := log.GetLogEndOffset()
	fp.mu.Lock()
	hw := resp.HighWatermark
	if hw > newLEO {
		hw = newLEO
	}
	if hw > fp.hw {
		fp.hw = hw
	}
	hwNow := fp.hw
	fp.mu.Unlock()

	rm.hwCheckpoint.set(partitionKey(topic, partition), hwNow)
	return true
}

// ---------------------------------------------------------------------------
// KIP-101 precise truncation
// ---------------------------------------------------------------------------

// epochEndQueryFunc asks the partition leader for the end offset of the
// largest leader epoch <= the given one. A returned foundEpoch < 0 means the
// leader has no usable epoch history for the request.
type epochEndQueryFunc func(epoch int32) (foundEpoch int32, endOffset int64, err error)

// truncateForEpochDivergence reconciles a follower log with its leader using
// leader-epoch history (KIP-101): it looks up the follower's last known epoch
// in its own checkpoint, asks the leader (via query) where that epoch ends,
// and truncates any local records past that point — records written under an
// epoch the leader never completed and therefore never committed.
//
// If the follower has no epoch history, or the leader reports none
// (foundEpoch < 0), nothing is truncated and the caller falls back to the
// coarse LEO-comparison reconciliation.
func truncateForEpochDivergence(log *logpkg.Log, topic string, partition int32, query epochEndQueryFunc) error {
	entries := log.EpochEntries()
	if len(entries) == 0 {
		return nil // no local history — fall back to LEO comparison
	}
	lastEpoch := entries[len(entries)-1].Epoch

	foundEpoch, endOffset, err := query(lastEpoch)
	if err != nil {
		return err
	}
	if foundEpoch < 0 {
		return nil // leader has no history — fall back to LEO comparison
	}

	leo := log.GetLogEndOffset()
	if endOffset < leo {
		logger.Warn("Truncating divergent log to leader epoch end offset",
			zap.String("topic", topic),
			zap.Int32("partition", partition),
			zap.Int32("local_last_epoch", lastEpoch),
			zap.Int32("leader_found_epoch", foundEpoch),
			zap.Int64("local_leo", leo),
			zap.Int64("truncate_to", endOffset),
			zap.Int64("records_discarded", leo-endOffset))
		if err := log.TruncateTo(endOffset); err != nil {
			return fmt.Errorf("truncate to %d: %w", endOffset, err)
		}
		log.TruncateEpochsFrom(endOffset)
	}
	return nil
}

// runEpochTruncationCheck performs the once-per-epoch divergence check
// against the current leader over gRPC. It returns false when the check
// could not complete (leader unreachable / not yet leader); the follower
// must not fetch until it succeeds, and it is retried on the next tick.
func (rm *ReplicaManager) runEpochTruncationCheck(fp *followerPartition, log *logpkg.Log, leaderAddr string) bool {
	query := func(epoch int32) (int32, int64, error) {
		cli, err := rm.brokerClient.client(leaderAddr)
		if err != nil {
			return 0, 0, err
		}
		ctx, cancel := context.WithTimeout(rm.ctx, 5*time.Second)
		defer cancel()
		resp, err := cli.OffsetForLeaderEpoch(ctx, &gofkav1.OffsetForLeaderEpochRequest{
			Topic:       fp.topic,
			Partition:   fp.partition,
			LeaderEpoch: epoch,
		})
		if err != nil {
			return 0, 0, err
		}
		if resp.Error != "" {
			return 0, 0, fmt.Errorf("offset-for-leader-epoch: %s", resp.Error)
		}
		return resp.LeaderEpoch, resp.EndOffset, nil
	}

	if err := truncateForEpochDivergence(log, fp.topic, fp.partition, query); err != nil {
		logger.Debug("Leader epoch divergence check failed; will retry",
			zap.String("topic", fp.topic),
			zap.Int32("partition", fp.partition),
			zap.String("leader", leaderAddr),
			zap.Error(err))
		return false
	}

	fp.mu.Lock()
	fp.truncated = true
	// Truncation must never leave the follower HW past its LEO.
	if leo := log.GetLogEndOffset(); fp.hw > leo {
		fp.hw = leo
	}
	fp.mu.Unlock()
	return true
}
