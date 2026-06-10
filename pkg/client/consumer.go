package client

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prashanth8983/gofka/api/v1"
	"google.golang.org/protobuf/proto"
)

// Record is a single message returned from Consume/Poll. It carries the
// partition and offset alongside the value so callers know where each
// message came from in a multi-partition consumer group.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Value     []byte
}

// Consumer represents a Gofka consumer client. A consumer may be assigned
// multiple partitions by the group coordinator; connections, offsets and
// fetch state are tracked per-partition.
type Consumer struct {
	mu            sync.RWMutex
	clusterClient *ClusterClient
	ctx           context.Context
	cancel        context.CancelFunc

	// Consumer group
	groupID    string
	memberID   string
	generation int32
	topic      string

	// Partition assignment and per-partition state. All maps are keyed by
	// partition ID and are always updated together under c.mu.
	assignedPartitions []int32
	partitionConns     map[int32]net.Conn
	partitionLeaders   map[int32]string // partitionID -> fetch target addr (for reconnect)
	partitionOffsets   map[int32]int64  // next offset to read per partition
	// partitionFollower marks partitions whose current fetch target is a
	// non-leader replica (rack-local follower).
	partitionFollower map[int32]bool
	// partitionLeaderOnly forces leader fetches for a partition after a
	// follower fetch failed, so a stale/dead follower never wedges
	// consumption.
	partitionLeaderOnly map[int32]bool

	// nextPartitionIdx is the round-robin cursor into assignedPartitions.
	// Incremented mod len after each fetch so no partition starves.
	nextPartitionIdx int

	autoCommit bool

	// readCommitted, when true, fetches with isolation_level=1 so only
	// records of committed transactions are returned.
	readCommitted bool
	// partitionLSO tracks the last-stable-offset reported by the broker for
	// each assigned partition (updated on every fetch).
	partitionLSO map[int32]int64

	// Configuration
	timeout              time.Duration
	batchSize            int
	PollTimeout          time.Duration
	sec                  *SecurityConfig
	clientRack           string
	preferClosestReplica bool

	// Background goroutines
	heartbeatStop chan struct{}
	commitStop    chan struct{}

	// rejoining guards against concurrent rebalance handling: only one
	// rejoin (commit → join → sync → apply) may run at a time.
	rejoining int32
}

// ConsumerConfig holds configuration for a consumer.
type ConsumerConfig struct {
	GroupID     string
	Topic       string
	AutoCommit  bool
	Timeout     time.Duration
	BatchSize   int
	PollTimeout time.Duration
	// Security configures TLS/SASL for the consumer's direct connections to
	// partition leaders. Nil inherits the ClusterClient's SecurityConfig.
	Security *SecurityConfig

	// ClientRack is the rack / failure domain this consumer runs in (matched
	// against broker racks from metadata).
	ClientRack string
	// PreferClosestReplica enables KIP-392-style fetch-from-follower: when
	// set (and ClientRack is non-empty), fetches for a partition go to an
	// in-sync replica in the same rack as the consumer instead of the
	// leader, falling back to the leader when no same-rack ISR member
	// exists or when a follower fetch fails.
	//
	// Correctness note: a follower serves reads capped at its OWN high
	// watermark, which can momentarily lag the leader's. Consumers may
	// therefore see slightly higher fetch latency for the newest records —
	// the same trade-off Kafka makes for KIP-392 — but never uncommitted
	// data.
	PreferClosestReplica bool

	// ReadCommitted, when true, makes every fetch use isolation level
	// read_committed: only records of committed transactions are returned
	// (reads are capped at the partition's last stable offset, and records
	// of aborted transactions are filtered out). Default false preserves
	// the historical read_uncommitted behavior.
	ReadCommitted bool
}

// NewConsumer creates a new Consumer instance.
func NewConsumer(clusterClient *ClusterClient, config *ConsumerConfig) *Consumer {
	if config == nil {
		config = &ConsumerConfig{
			GroupID:     "default-group",
			Topic:       "",
			AutoCommit:  true,
			Timeout:     30 * time.Second,
			BatchSize:   100,
			PollTimeout: 100 * time.Millisecond,
		}
	}

	sec := config.Security
	if sec == nil && clusterClient != nil {
		sec = clusterClient.Security()
	}

	ctx, cancel := context.WithCancel(context.Background())

	hostname, _ := os.Hostname()
	memberID := fmt.Sprintf("%s-%s-%d", config.GroupID, hostname, time.Now().UnixNano())

	return &Consumer{
		clusterClient:    clusterClient,
		ctx:              ctx,
		cancel:           cancel,
		groupID:          config.GroupID,
		memberID:         memberID,
		topic:            config.Topic,
		autoCommit:       config.AutoCommit,
		timeout:          config.Timeout,
		batchSize:        config.BatchSize,
		PollTimeout:          config.PollTimeout,
		sec:                  sec,
		clientRack:           config.ClientRack,
		preferClosestReplica: config.PreferClosestReplica,
		readCommitted:        config.ReadCommitted,
		partitionLSO:         make(map[int32]int64),
		partitionConns:       make(map[int32]net.Conn),
		partitionLeaders:     make(map[int32]string),
		partitionOffsets:     make(map[int32]int64),
		partitionFollower:    make(map[int32]bool),
		partitionLeaderOnly:  make(map[int32]bool),
		heartbeatStop:        make(chan struct{}),
		commitStop:           make(chan struct{}),
	}
}

// Close closes the consumer, leaving the consumer group and stopping
// background goroutines.
func (c *Consumer) Close() error {
	c.cancel()

	select {
	case c.heartbeatStop <- struct{}{}:
	default:
	}
	select {
	case c.commitStop <- struct{}{}:
	default:
	}

	if c.groupID != "" && c.memberID != "" {
		_ = c.clusterClient.LeaveGroup(c.groupID, c.memberID)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	var firstErr error
	for p, conn := range c.partitionConns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		delete(c.partitionConns, p)
	}
	return firstErr
}

// resolvePartitionLeaders looks up metadata for the subscribed topic and
// records the fetch target address for each assigned partition. The target
// is normally the partition leader; with PreferClosestReplica set it may be
// a same-rack in-sync follower (see pickReadReplica). Partitions flagged in
// partitionLeaderOnly (after a failed follower fetch) always resolve to the
// leader. Must be called with c.mu held.
func (c *Consumer) resolvePartitionLeaders() error {
	metadataResp, err := c.clusterClient.GetMetadata([]string{c.topic})
	if err != nil {
		return fmt.Errorf("failed to get metadata: %w", err)
	}

	brokerAddrs := make(map[string]string, len(metadataResp.Brokers))
	brokerRacks := make(map[string]string, len(metadataResp.Brokers))
	for _, b := range metadataResp.Brokers {
		brokerAddrs[b.Id] = b.Addr
		brokerRacks[b.Id] = b.Rack
	}

	partitionLeaderID := make(map[int32]string)
	partitionISR := make(map[int32][]string)
	for _, t := range metadataResp.Topics {
		if t.Name != c.topic {
			continue
		}
		for _, part := range t.Partitions {
			partitionLeaderID[part.Id] = part.Leader
			partitionISR[part.Id] = part.Isr
		}
	}

	for _, p := range c.assignedPartitions {
		leaderID, ok := partitionLeaderID[p]
		if !ok {
			return fmt.Errorf("partition %d not found in metadata for topic %s", p, c.topic)
		}

		targetID := leaderID
		if c.preferClosestReplica && !c.partitionLeaderOnly[p] {
			targetID = pickReadReplica(leaderID, partitionISR[p], brokerRacks, c.clientRack)
		}
		addr, ok := brokerAddrs[targetID]
		if !ok && targetID != leaderID {
			// Same-rack replica without a resolvable address — use the leader.
			targetID = leaderID
			addr, ok = brokerAddrs[targetID]
		}
		if !ok {
			return fmt.Errorf("leader broker %s for partition %d not found in metadata", leaderID, p)
		}
		if old := c.partitionLeaders[p]; old != "" && old != addr {
			// Target moved (leadership change or different replica chosen):
			// drop the stale connection so the next fetch dials the new target.
			if conn, cok := c.partitionConns[p]; cok {
				conn.Close()
				delete(c.partitionConns, p)
			}
		}
		c.partitionLeaders[p] = addr
		c.partitionFollower[p] = targetID != leaderID
	}

	return nil
}

// pickReadReplica chooses which broker a consumer should fetch a partition
// from, KIP-392 style. Preference order:
//
//  1. the leader, when its rack matches clientRack (freshest data, no
//     downside);
//  2. the first (sorted-order deterministic) in-sync replica whose rack
//     matches clientRack;
//  3. the leader (no rack configured, empty ISR, or no same-rack replica).
//
// Only ISR members are eligible: an out-of-sync replica could be arbitrarily
// far behind. Note that even an in-sync follower serves reads capped at its
// OWN high watermark, which can lag the leader's slightly — the same
// trade-off Kafka makes for fetch-from-follower.
func pickReadReplica(leader string, isr []string, brokerRacks map[string]string, clientRack string) string {
	if clientRack == "" {
		return leader
	}
	if brokerRacks[leader] == clientRack {
		return leader
	}
	candidates := append([]string(nil), isr...)
	sort.Strings(candidates)
	for _, id := range candidates {
		if id != leader && brokerRacks[id] == clientRack {
			return id
		}
	}
	return leader
}

// connForPartition returns a cached connection to the leader of the given
// partition, dialing a new one if necessary. Takes c.mu internally.
func (c *Consumer) connForPartition(partition int32) (net.Conn, error) {
	c.mu.RLock()
	conn, ok := c.partitionConns[partition]
	addr := c.partitionLeaders[partition]
	c.mu.RUnlock()

	if ok {
		return conn, nil
	}
	if addr == "" {
		// Leader not yet resolved for this partition — do it now.
		c.mu.Lock()
		if err := c.resolvePartitionLeaders(); err != nil {
			c.mu.Unlock()
			return nil, err
		}
		addr = c.partitionLeaders[partition]
		c.mu.Unlock()
		if addr == "" {
			return nil, fmt.Errorf("no leader known for partition %d", partition)
		}
	}

	newConn, err := dialBroker(addr, c.timeout, c.sec)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to leader %s for partition %d: %w", addr, partition, err)
	}

	c.mu.Lock()
	// Another goroutine may have raced us — close ours and return the cached one.
	if existing, ok := c.partitionConns[partition]; ok {
		c.mu.Unlock()
		newConn.Close()
		return existing, nil
	}
	c.partitionConns[partition] = newConn
	c.mu.Unlock()

	return newConn, nil
}

// dropConn drops the cached connection for a partition so the next fetch
// will reconnect. Used on network errors.
func (c *Consumer) dropConn(partition int32) {
	c.mu.Lock()
	if conn, ok := c.partitionConns[partition]; ok {
		conn.Close()
		delete(c.partitionConns, partition)
	}
	c.mu.Unlock()
}

// failFetchTarget handles a fetch failure on a partition's connection. The
// cached connection is always dropped; when the failed target was a
// rack-local follower the partition is additionally pinned to leader-only
// fetches and its target address cleared, so the next fetch re-resolves to
// the leader. This guarantees a stale or dead follower can never wedge
// consumption of a partition.
func (c *Consumer) failFetchTarget(partition int32) {
	c.mu.Lock()
	if conn, ok := c.partitionConns[partition]; ok {
		conn.Close()
		delete(c.partitionConns, partition)
	}
	if c.partitionFollower[partition] {
		c.partitionFollower[partition] = false
		c.partitionLeaderOnly[partition] = true
		// Force re-resolution: connForPartition re-runs
		// resolvePartitionLeaders, which now picks the leader.
		delete(c.partitionLeaders, partition)
	}
	c.mu.Unlock()
}

// Subscribe subscribes to a topic and joins the consumer group. It performs
// the JoinGroup/SyncGroup handshake, fetches committed offsets for every
// assigned partition, resolves leaders, and starts the background
// heartbeat and auto-commit loops. The initial join shares the same
// join→sync→apply path used for rebalances (joinAndSync), so there is a
// single code path for assignment changes.
func (c *Consumer) Subscribe(topic string) error {
	c.mu.Lock()
	c.topic = topic
	c.mu.Unlock()

	if err := c.joinAndSync(); err != nil {
		return err
	}

	go c.heartbeatLoop()
	if c.autoCommit {
		go c.autoCommitLoop()
	}

	return nil
}

// joinAndSync performs the JoinGroup/SyncGroup handshake (reusing the current
// memberID so the coordinator treats this as the same member) and applies the
// resulting assignment incrementally via applyAssignment.
func (c *Consumer) joinAndSync() error {
	c.mu.RLock()
	groupID := c.groupID
	memberID := c.memberID
	topic := c.topic
	c.mu.RUnlock()

	joinResp, err := c.clusterClient.JoinGroup(
		groupID,
		memberID,
		"gofka-go-client",
		"",
		30000, // 30s session timeout
		[]string{topic},
	)
	if err != nil {
		return fmt.Errorf("failed to join group: %w", err)
	}

	c.mu.Lock()
	c.memberID = joinResp.MemberId
	c.generation = joinResp.Generation
	memberID = c.memberID
	generation := c.generation
	c.mu.Unlock()

	syncResp, err := c.clusterClient.SyncGroup(groupID, memberID, generation)
	if err != nil {
		return fmt.Errorf("failed to sync group: %w", err)
	}

	c.mu.Lock()
	c.generation = syncResp.Generation
	c.mu.Unlock()

	// Apply the new assignment incrementally: retained partitions keep their
	// connections and offsets untouched; only revoked partitions are torn
	// down and only newly assigned partitions fetch a committed offset.
	c.applyAssignment(syncResp.AssignedPartitions, func(p int32) int64 {
		committed, err := c.clusterClient.FetchOffset(groupID, topic, p)
		if err != nil || committed < 0 {
			return 0
		}
		return committed
	})

	return nil
}

// rejoin handles a rebalance notification: it best-effort commits the current
// offsets for every owned partition (so the next owner resumes where we
// stopped), then re-runs the join/sync handshake and applies the new
// assignment incrementally. Concurrent rejoins collapse into one via the
// rejoining flag.
func (c *Consumer) rejoin() error {
	if !atomic.CompareAndSwapInt32(&c.rejoining, 0, 1) {
		return nil // a rejoin is already in flight
	}
	defer atomic.StoreInt32(&c.rejoining, 0)

	// Commit what we have consumed so far for ALL currently owned partitions
	// before any of them can be revoked. Best-effort: a failed commit only
	// costs duplicate delivery, never lost ownership of the rebalance.
	_ = c.CommitCurrentOffsets()

	return c.joinAndSync()
}

// applyAssignment diffs newPartitions against the current assignment and
// applies the change incrementally under c.mu:
//   - REVOKED partitions: connection closed and removed, offset and leader
//     entries deleted;
//   - RETAINED partitions: connections/offsets/leaders untouched — consumption
//     continues without interruption;
//   - NEWLY ASSIGNED partitions: fetchOffset is consulted (outside c.mu) for
//     the starting offset (negative values are clamped to 0).
//
// The round-robin cursor is reduced modulo the new assignment length so it
// stays valid. Concurrent Consume/Poll calls are safe: they snapshot the
// assignment under RLock and tolerate the swap.
func (c *Consumer) applyAssignment(newPartitions []int32, fetchOffset func(partition int32) int64) {
	c.mu.RLock()
	oldSet := make(map[int32]bool, len(c.assignedPartitions))
	for _, p := range c.assignedPartitions {
		oldSet[p] = true
	}
	c.mu.RUnlock()

	newSet := make(map[int32]bool, len(newPartitions))
	added := make([]int32, 0)
	for _, p := range newPartitions {
		newSet[p] = true
		if !oldSet[p] {
			added = append(added, p)
		}
	}

	// Fetch committed offsets for newly assigned partitions outside c.mu so
	// slow lookups never block concurrent consumption.
	addedOffsets := make(map[int32]int64, len(added))
	for _, p := range added {
		var off int64
		if fetchOffset != nil {
			off = fetchOffset(p)
		}
		if off < 0 {
			off = 0
		}
		addedOffsets[p] = off
	}

	c.mu.Lock()
	// Revoke: tear down state only for partitions we no longer own.
	for p := range oldSet {
		if newSet[p] {
			continue
		}
		if conn, ok := c.partitionConns[p]; ok {
			conn.Close()
			delete(c.partitionConns, p)
		}
		delete(c.partitionOffsets, p)
		delete(c.partitionLeaders, p)
		delete(c.partitionFollower, p)
		delete(c.partitionLeaderOnly, p)
		delete(c.partitionLSO, p)
	}
	// Add: start newly assigned partitions from their committed offset.
	for _, p := range added {
		c.partitionOffsets[p] = addedOffsets[p]
	}
	c.assignedPartitions = append([]int32(nil), newPartitions...)
	if n := len(c.assignedPartitions); n > 0 {
		c.nextPartitionIdx %= n
	} else {
		c.nextPartitionIdx = 0
	}
	// Best-effort leader resolution for the new partitions; failures here
	// surface later in fetch (which retries resolution on demand).
	if c.clusterClient != nil {
		_ = c.resolvePartitionLeaders()
	}
	c.mu.Unlock()
}

// isRebalanceError reports whether a heartbeat error indicates that the group
// is rebalancing (coordinator messages start with "rebalance in progress";
// generation mismatches are matched too for older coordinators). The match is
// substring-based because the broker wraps the coordinator's message.
func isRebalanceError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "rebalance in progress") ||
		strings.Contains(msg, "generation mismatch")
}

// Poll fetches the next batch of records. Returns nil with no error when
// there are no new messages available within PollTimeout.
func (c *Consumer) Poll() ([]Record, error) {
	records, err := c.Consume()
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		select {
		case <-time.After(c.PollTimeout):
		case <-c.ctx.Done():
			return nil, c.ctx.Err()
		}
		return nil, nil
	}
	return records, nil
}

// Consume walks the assigned partitions in round-robin order, returning
// records from the first partition with new data. Returns an empty slice
// (no error) if every partition is caught up.
func (c *Consumer) Consume() ([]Record, error) {
	c.mu.RLock()
	partitions := append([]int32(nil), c.assignedPartitions...)
	startIdx := c.nextPartitionIdx
	c.mu.RUnlock()

	if len(partitions) == 0 {
		return nil, nil
	}

	// Walk all partitions at most once, starting from the round-robin cursor.
	for i := 0; i < len(partitions); i++ {
		idx := (startIdx + i) % len(partitions)
		p := partitions[idx]

		records, err := c.fetchPartition(p)
		if err != nil {
			// Advance the cursor so a single broken partition doesn't
			// permanently block the others.
			c.advanceCursor(len(partitions))
			return nil, err
		}
		if len(records) > 0 {
			// Next call resumes from the partition after this one.
			c.mu.Lock()
			c.nextPartitionIdx = (idx + 1) % len(partitions)
			c.mu.Unlock()
			return records, nil
		}
	}

	// All partitions returned empty. Advance cursor anyway so the next poll
	// starts from a different partition.
	c.advanceCursor(len(partitions))
	return nil, nil
}

// advanceCursor moves the round-robin index forward by one position.
func (c *Consumer) advanceCursor(n int) {
	if n == 0 {
		return
	}
	c.mu.Lock()
	c.nextPartitionIdx = (c.nextPartitionIdx + 1) % n
	c.mu.Unlock()
}

// fetchPartition issues a single ConsumeRequest for one partition and
// advances that partition's offset by the number of messages returned.
func (c *Consumer) fetchPartition(partition int32) ([]Record, error) {
	c.mu.RLock()
	topic := c.topic
	offset := c.partitionOffsets[partition]
	c.mu.RUnlock()

	conn, err := c.connForPartition(partition)
	if err != nil {
		return nil, err
	}

	var isolation int32
	if c.readCommitted {
		isolation = 1
	}
	req := &gofkav1.Request{
		Value: &gofkav1.Request_ConsumeRequest{
			ConsumeRequest: &gofkav1.ConsumeRequest{
				Topic:          topic,
				Partition:      partition,
				Offset:         offset,
				IsolationLevel: isolation,
			},
		},
	}

	reqBuf, err := proto.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	conn.SetWriteDeadline(time.Now().Add(c.timeout))
	if err := binary.Write(conn, binary.BigEndian, uint32(len(reqBuf))); err != nil {
		c.failFetchTarget(partition)
		return nil, fmt.Errorf("write length failed for partition %d: %w", partition, err)
	}
	if _, err := conn.Write(reqBuf); err != nil {
		c.failFetchTarget(partition)
		return nil, fmt.Errorf("write request failed for partition %d: %w", partition, err)
	}

	conn.SetReadDeadline(time.Now().Add(c.timeout))
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, lenBuf); err != nil {
		c.failFetchTarget(partition)
		return nil, fmt.Errorf("read length failed for partition %d: %w", partition, err)
	}
	msgLen := binary.BigEndian.Uint32(lenBuf)

	respBuf := make([]byte, msgLen)
	if _, err := io.ReadFull(conn, respBuf); err != nil {
		c.failFetchTarget(partition)
		return nil, fmt.Errorf("read response failed for partition %d: %w", partition, err)
	}

	resp := &gofkav1.Response{}
	if err := proto.Unmarshal(respBuf, resp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	consumeResp, ok := resp.Value.(*gofkav1.Response_ConsumeResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type: %T", resp.Value)
	}

	// Record the partition's last stable offset (first offset still held by
	// an open transaction) so callers can observe transaction progress.
	c.mu.Lock()
	c.partitionLSO[partition] = consumeResp.ConsumeResponse.LastStableOffset
	c.mu.Unlock()

	msgs := consumeResp.ConsumeResponse.Messages

	// The broker reports the offset to resume from: it can exceed
	// offset + len(msgs) because transaction control records and (under
	// read_committed) records of aborted transactions are filtered out of
	// the batch but still occupy offsets. Older brokers report 0; fall back
	// to counting messages.
	nextOffset := consumeResp.ConsumeResponse.NextOffset
	if nextOffset < offset+int64(len(msgs)) {
		nextOffset = offset + int64(len(msgs))
	}

	if len(msgs) == 0 {
		if nextOffset > offset {
			// Every record in the fetched range was filtered (aborted
			// transaction / control markers): skip past them.
			c.mu.Lock()
			c.partitionOffsets[partition] = nextOffset
			c.mu.Unlock()
		}
		return nil, nil
	}

	records := make([]Record, len(msgs))
	for i, m := range msgs {
		// Best-effort per-record offset: exact when the batch contains no
		// filtered offsets (nextOffset == offset+len), which is the common
		// case for non-transactional topics.
		records[i] = Record{
			Topic:     topic,
			Partition: partition,
			Offset:    offset + int64(i),
			Value:     m,
		}
	}

	c.mu.Lock()
	c.partitionOffsets[partition] = nextOffset
	c.mu.Unlock()

	return records, nil
}

// CommitOffset commits the given offset for a specific partition.
func (c *Consumer) CommitOffset(partition int32, offset int64) error {
	c.mu.RLock()
	groupID := c.groupID
	topic := c.topic
	c.mu.RUnlock()

	return c.clusterClient.CommitOffset(groupID, topic, partition, offset, "")
}

// CommitCurrentOffsets commits the current next-to-read offset for every
// assigned partition. Errors are surfaced as a combined error listing
// every partition that failed.
func (c *Consumer) CommitCurrentOffsets() error {
	c.mu.RLock()
	topic := c.topic
	groupID := c.groupID
	commits := make(map[int32]int64, len(c.partitionOffsets))
	for p, off := range c.partitionOffsets {
		commits[p] = off
	}
	c.mu.RUnlock()

	var firstErr error
	for p, off := range commits {
		if off <= 0 {
			continue
		}
		if err := c.clusterClient.CommitOffset(groupID, topic, p, off, ""); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("commit partition %d: %w", p, err)
		}
	}
	return firstErr
}

// GetAssignedPartitions returns the partitions assigned to this consumer.
func (c *Consumer) GetAssignedPartitions() []int32 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]int32{}, c.assignedPartitions...)
}

// LastStableOffset returns the last stable offset (first offset still held
// by an open transaction) the broker reported for a partition on the most
// recent fetch, or 0 if the partition has not been fetched yet.
func (c *Consumer) LastStableOffset(partition int32) int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.partitionLSO[partition]
}

// GetPartitionOffset returns the next-to-read offset for a partition.
func (c *Consumer) GetPartitionOffset(partition int32) int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.partitionOffsets[partition]
}

// SetPartitionOffset sets the next-to-read offset for a partition (for seeking).
func (c *Consumer) SetPartitionOffset(partition int32, offset int64) {
	c.mu.Lock()
	c.partitionOffsets[partition] = offset
	c.mu.Unlock()
}

// heartbeatLoop sends periodic heartbeats to the consumer group coordinator.
// A "rebalance in progress" (or generation mismatch) response triggers an
// incremental rejoin; any other error is tolerated, but three consecutive
// failures also trigger a rejoin in case this member was expelled.
func (c *Consumer) heartbeatLoop() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	consecutiveFailures := 0
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.heartbeatStop:
			return
		case <-ticker.C:
			c.mu.RLock()
			groupID := c.groupID
			memberID := c.memberID
			generation := c.generation
			c.mu.RUnlock()

			if groupID == "" || memberID == "" {
				continue
			}
			err := c.clusterClient.Heartbeat(groupID, memberID, generation)
			if err == nil {
				consecutiveFailures = 0
				continue
			}
			if isRebalanceError(err) {
				consecutiveFailures = 0
				_ = c.rejoin()
				continue
			}
			consecutiveFailures++
			if consecutiveFailures >= 3 {
				consecutiveFailures = 0
				_ = c.rejoin()
			}
		}
	}
}

// autoCommitLoop periodically commits current per-partition offsets.
func (c *Consumer) autoCommitLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.commitStop:
			return
		case <-ticker.C:
			_ = c.CommitCurrentOffsets()
		}
	}
}
