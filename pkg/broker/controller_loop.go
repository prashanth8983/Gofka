package broker

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// controllerState is the controller-side (Raft leader) view of broker
// liveness. Heartbeats arrive over gRPC; the failover monitor turns silence
// into leadership changes.
type controllerState struct {
	mu       sync.Mutex
	lastSeen map[string]time.Time
	// leaderSince is when this broker last acquired Raft leadership (zero if
	// the post-acquisition hook has not run yet). Liveness judgments and
	// offsets-topic provisioning are anchored to it because lastSeen is
	// in-memory and per-broker: a freshly elected controller has never
	// received a heartbeat.
	leaderSince time.Time
}

const (
	brokerHeartbeatInterval = 2 * time.Second
	// brokerSessionTimeout is how long a broker may be silent before the
	// controller declares it dead and moves its partition leaderships.
	brokerSessionTimeout = 9 * time.Second
	// offsetsTopicProvisionDelay is how long a controller must have held Raft
	// leadership before it provisions the internal offsets topic. It gives
	// brokers that are about to join a forming cluster time to register, so
	// the topic's replication factor reflects the real cluster size.
	offsetsTopicProvisionDelay = 6 * time.Second
)

func newControllerState() *controllerState {
	return &controllerState{lastSeen: make(map[string]time.Time)}
}

// startControllerLoops launches the heartbeat sender (every broker) and the
// failover monitor (acts only while this node is the Raft leader).
func (b *Broker) startControllerLoops() {
	go b.heartbeatLoop()
	go b.failoverMonitorLoop()
	go b.producerStateJanitor()
	go b.offsetsTopicLoop()
	go b.txnJanitorLoop()
}

// offsetsTopicLoop makes sure the internal consumer-offsets topic exists with
// a compaction cleanup policy. Only the controller (Raft leader) acts; the
// check is cheap and idempotent so it simply runs on a timer.
func (b *Broker) offsetsTopicLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			b.ensureOffsetsTopic()
			b.ensureTxnTopicProvisioned()
		}
	}
}

// ensureTxnTopicProvisioned provisions metadata.TxnTopicName (the compacted
// transaction-state topic) when this broker is the controller, mirroring
// ensureOffsetsTopic: same stabilization gating before creation, replication
// factor min(3, brokerCount), and cleanup.policy=compact applied afterwards.
// The transaction coordinator additionally provisions the topic lazily on
// first transactional use (txnCoordinator.ensureTxnTopic) — this loop is the
// background path that also repairs the compaction policy.
func (b *Broker) ensureTxnTopicProvisioned() {
	if b.consensus == nil || !b.consensus.IsLeader() {
		return
	}
	brokers := b.metadataStore.GetBrokers()
	if len(brokers) == 0 {
		return
	}

	topic, exists := b.metadataStore.GetTopic(metadata.TxnTopicName)
	if !exists {
		// Same cluster-forming gates as the offsets topic so a multi-broker
		// cluster does not bake RF=1 into the txn topic forever.
		b.controller.mu.Lock()
		leaderSince := b.controller.leaderSince
		b.controller.mu.Unlock()
		if leaderSince.IsZero() || time.Since(leaderSince) < offsetsTopicProvisionDelay {
			return
		}
		if len(brokers) < b.consensus.PeerCount() {
			return
		}
		rf := int32(min(3, len(brokers)))
		if err := b.CreateTopicWithReplication(metadata.TxnTopicName, metadata.DefaultTxnTopicPartitions, rf); err != nil {
			logger.Warn("Failed to provision txn topic", zap.Error(err))
			return
		}
		topic, exists = b.metadataStore.GetTopic(metadata.TxnTopicName)
		if !exists {
			return
		}
		logger.Info("Provisioned internal txn topic",
			zap.String("topic", metadata.TxnTopicName),
			zap.Int32("partitions", metadata.DefaultTxnTopicPartitions),
			zap.Int32("replication_factor", rf))
	}

	if topic.ConfigString(metadata.ConfigCleanupPolicy, "") == metadata.CleanupPolicyCompact {
		return // fully provisioned
	}

	updated := &metadata.Topic{
		Name:              topic.Name,
		NumPartitions:     topic.NumPartitions,
		ReplicationFactor: topic.ReplicationFactor,
		Config: map[string]string{
			metadata.ConfigCleanupPolicy: metadata.CleanupPolicyCompact,
		},
	}
	cmd, err := metadata.NewCommand("update_topic", updated)
	if err != nil {
		logger.Warn("Failed to build txn topic config update", zap.Error(err))
		return
	}
	if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
		logger.Warn("Failed to apply txn topic config update", zap.Error(err))
	}
}

// ensureOffsetsTopic provisions metadata.OffsetsTopicName when this broker is
// the controller and at least one broker is registered. The topic is created
// through Raft with replication factor min(3, brokerCount) and then has
// cleanup.policy=compact applied via an update_topic command (so the offsets
// log retains only the latest commit per group/topic/partition key).
func (b *Broker) ensureOffsetsTopic() {
	if b.consensus == nil || !b.consensus.IsLeader() {
		return
	}
	brokers := b.metadataStore.GetBrokers()
	if len(brokers) == 0 {
		return
	}

	topic, exists := b.metadataStore.GetTopic(metadata.OffsetsTopicName)
	if !exists {
		// Hold off provisioning while the cluster is still forming, otherwise
		// a multi-broker cluster whose controller bootstrapped a few seconds
		// before the other brokers registered would bake replication-factor 1
		// into the offsets topic forever:
		//   - every current Raft voter must be registered as a broker, and
		//   - leadership must have been held for a short stabilization window
		//     (leaderSince is set by onBecomeController) so brokers that are
		//     about to join have a chance to do so.
		b.controller.mu.Lock()
		leaderSince := b.controller.leaderSince
		b.controller.mu.Unlock()
		if leaderSince.IsZero() || time.Since(leaderSince) < offsetsTopicProvisionDelay {
			return
		}
		if len(brokers) < b.consensus.PeerCount() {
			return
		}
		rf := int32(min(3, len(brokers)))
		if err := b.CreateTopicWithReplication(metadata.OffsetsTopicName, metadata.DefaultOffsetsTopicPartitions, rf); err != nil {
			logger.Warn("Failed to provision offsets topic", zap.Error(err))
			return
		}
		topic, exists = b.metadataStore.GetTopic(metadata.OffsetsTopicName)
		if !exists {
			return
		}
		logger.Info("Provisioned internal offsets topic",
			zap.String("topic", metadata.OffsetsTopicName),
			zap.Int32("partitions", metadata.DefaultOffsetsTopicPartitions),
			zap.Int32("replication_factor", rf))
	}

	if topic.ConfigString(metadata.ConfigCleanupPolicy, "") == metadata.CleanupPolicyCompact {
		return // fully provisioned
	}

	updated := &metadata.Topic{
		Name:              topic.Name,
		NumPartitions:     topic.NumPartitions,
		ReplicationFactor: topic.ReplicationFactor,
		Config: map[string]string{
			metadata.ConfigCleanupPolicy: metadata.CleanupPolicyCompact,
		},
	}
	cmd, err := metadata.NewCommand("update_topic", updated)
	if err != nil {
		logger.Warn("Failed to build offsets topic config update", zap.Error(err))
		return
	}
	if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
		logger.Warn("Failed to apply offsets topic config update", zap.Error(err))
	}
}

func (b *Broker) heartbeatLoop() {
	ticker := time.NewTicker(brokerHeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			b.sendBrokerHeartbeat()
		}
	}
}

func (b *Broker) sendBrokerHeartbeat() {
	req := &gofkav1.BrokerHeartbeatRequest{
		NodeId:     b.nodeID,
		BrokerAddr: b.addr,
		Rack:       b.rack,
		Partitions: b.replicationManager.LeaderStatuses(),
	}

	if b.consensus != nil && b.consensus.IsLeader() {
		// We are the controller — record locally, no RPC needed.
		b.handleBrokerHeartbeat(req)
		return
	}

	addr := b.controllerGRPCAddr()
	if addr == "" {
		return
	}
	resp, err := b.replicationManager.brokerClient.SendBrokerHeartbeat(addr, req)
	if err != nil {
		logger.Debug("Broker heartbeat failed", zap.String("controller", addr), zap.Error(err))
		return
	}
	if !resp.Success && resp.Error != "" {
		logger.Debug("Broker heartbeat rejected", zap.String("error", resp.Error))
	}
}

// controllerGRPCAddr resolves the current Raft leader's gRPC address using
// the raft-port convention (raft = broker + 10000, gRPC = broker + 1000).
func (b *Broker) controllerGRPCAddr() string {
	if b.consensus == nil {
		return ""
	}
	raftAddr := string(b.consensus.GetLeader())
	if raftAddr == "" {
		return ""
	}
	host, port, ok := splitHostPort(raftAddr)
	if !ok {
		return ""
	}
	brokerPort := port - 10000
	if brokerPort <= 0 {
		return ""
	}
	if host == "" {
		host = "127.0.0.1"
	}
	return fmt.Sprintf("%s:%d", host, brokerPort+1000)
}

// handleBrokerHeartbeat is the controller-side processing of one heartbeat:
// record liveness, make sure the broker is registered in replicated
// metadata, and persist any ISR changes the leader reports.
func (b *Broker) handleBrokerHeartbeat(req *gofkav1.BrokerHeartbeatRequest) {
	b.controller.mu.Lock()
	b.controller.lastSeen[req.NodeId] = time.Now()
	b.controller.mu.Unlock()

	// Register unknown brokers in replicated metadata, and re-register known
	// brokers whose rack changed (e.g. a broker restarted with --rack set).
	existing, known := b.metadataStore.GetBroker(req.NodeId)
	if (!known && req.BrokerAddr != "") || (known && existing.Rack != req.Rack) {
		addr := req.BrokerAddr
		if addr == "" && known {
			addr = existing.Addr
		}
		cmd, err := metadata.NewCommand("add_broker", &metadata.Broker{ID: req.NodeId, Addr: addr, Rack: req.Rack})
		if err == nil {
			if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
				logger.Warn("Failed to register broker via Raft", zap.String("broker", req.NodeId), zap.Error(err))
			}
		}
	}

	// Persist ISR changes reported by partition leaders, but only when the
	// reporter is still the leader at the current epoch (fencing).
	for _, ps := range req.Partitions {
		p, ok := b.metadataStore.GetPartition(ps.Topic, ps.Partition)
		if !ok || p.Leader != req.NodeId || p.LeaderEpoch != ps.LeaderEpoch {
			continue
		}
		if sameStringSet(p.ISR, ps.Isr) {
			continue
		}
		updated := *p
		updated.ISR = append([]string(nil), ps.Isr...)
		cmd, err := metadata.NewCommand("update_partition", &updated)
		if err != nil {
			continue
		}
		if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
			logger.Warn("Failed to persist ISR change",
				zap.String("topic", ps.Topic),
				zap.Int32("partition", ps.Partition),
				zap.Error(err))
		}
	}
}

func sameStringSet(a, c []string) bool {
	if len(a) != len(c) {
		return false
	}
	as := append([]string(nil), a...)
	cs := append([]string(nil), c...)
	sort.Strings(as)
	sort.Strings(cs)
	for i := range as {
		if as[i] != cs[i] {
			return false
		}
	}
	return true
}

// failoverMonitorLoop watches broker liveness and re-elects partition
// leaders when their broker dies. Only the Raft leader acts.
func (b *Broker) failoverMonitorLoop() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	wasLeader := false
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			isLeader := b.consensus != nil && b.consensus.IsLeader()
			if isLeader && !wasLeader {
				b.onBecomeController()
			}
			wasLeader = isLeader
			if isLeader {
				b.runFailoverCheck()
			}
		}
	}
}

// onBecomeController runs once each time this broker acquires Raft
// leadership. It repairs two pieces of controller state that do not travel
// with leadership:
//
//  1. Liveness clocks. controllerState.lastSeen is in-memory and only ever
//     populated by heartbeats arriving at the CURRENT controller, so a newly
//     elected controller would otherwise have an empty map and
//     runFailoverCheck (which only inspects lastSeen entries) would never
//     declare a dead broker dead — partition failover would simply never
//     fire after Raft leadership moved. Seeding every registered broker with
//     time.Now() starts each 9s session clock at leadership acquisition:
//     live brokers refresh theirs within one 2s heartbeat, dead ones expire.
//
//  2. Replicated broker registration. Every broker adds itself to its own
//     metadataStore directly in Start() (bypassing Raft), and
//     handleBrokerHeartbeat only raft-applies add_broker for brokers it does
//     not already know. The bootstrap controller therefore never appears in
//     the replicated log, and brokers that join later cannot resolve its
//     address (breaking replica fetch and coordinator routing for
//     partitions it leads). Re-applying add_broker for every locally known
//     broker is idempotent and makes the replicated view complete.
func (b *Broker) onBecomeController() {
	now := time.Now()
	brokers := b.metadataStore.GetBrokers()

	b.controller.mu.Lock()
	b.controller.leaderSince = now
	for _, br := range brokers {
		b.controller.lastSeen[br.ID] = now
	}
	b.controller.mu.Unlock()

	for _, br := range brokers {
		cmd, err := metadata.NewCommand("add_broker", br)
		if err != nil {
			continue
		}
		if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
			logger.Warn("Failed to raft-register broker on controller change",
				zap.String("broker", br.ID), zap.Error(err))
		}
	}

	logger.Info("Acquired controller leadership",
		zap.String("node_id", b.nodeID),
		zap.Int("seeded_brokers", len(brokers)))
}

func (b *Broker) runFailoverCheck() {
	now := time.Now()

	b.controller.mu.Lock()
	dead := make(map[string]bool)
	for id, seen := range b.controller.lastSeen {
		if id != b.nodeID && now.Sub(seen) > brokerSessionTimeout {
			dead[id] = true
		}
	}
	b.controller.mu.Unlock()

	if len(dead) == 0 {
		return
	}

	alive := func(id string) bool {
		if id == b.nodeID {
			return true
		}
		b.controller.mu.Lock()
		seen, ok := b.controller.lastSeen[id]
		b.controller.mu.Unlock()
		return ok && now.Sub(seen) <= brokerSessionTimeout
	}

	for _, topic := range b.metadataStore.GetTopics() {
		for _, p := range b.metadataStore.GetPartitions(topic.Name) {
			if !dead[p.Leader] {
				continue
			}
			b.electNewLeader(p, alive)
		}
	}
}

// electNewLeader moves leadership of a partition off a dead broker. The new
// leader is chosen from the ISR (clean election); if no ISR member is alive,
// any live replica is used as a last resort (unclean election — may lose
// recently committed records) and loudly logged.
func (b *Broker) electNewLeader(p *metadata.Partition, alive func(string) bool) {
	var newLeader string
	for _, id := range p.ISR {
		if id != p.Leader && alive(id) {
			newLeader = id
			break
		}
	}
	unclean := false
	if newLeader == "" {
		for _, id := range p.Replicas {
			if id != p.Leader && alive(id) {
				newLeader = id
				unclean = true
				break
			}
		}
	}
	if newLeader == "" {
		logger.Error("No live replica available for partition leadership",
			zap.String("topic", p.TopicName),
			zap.Int32("partition", p.ID),
			zap.String("dead_leader", p.Leader))
		return
	}
	if unclean {
		logger.Error("UNCLEAN leader election — committed records may be lost",
			zap.String("topic", p.TopicName),
			zap.Int32("partition", p.ID),
			zap.String("new_leader", newLeader))
	}

	newISR := make([]string, 0, len(p.ISR))
	for _, id := range p.ISR {
		if id != p.Leader && alive(id) {
			newISR = append(newISR, id)
		}
	}
	if len(newISR) == 0 {
		newISR = []string{newLeader}
	}

	updated := *p
	updated.Leader = newLeader
	updated.LeaderEpoch = p.LeaderEpoch + 1
	updated.ISR = newISR

	cmd, err := metadata.NewCommand("update_partition", &updated)
	if err != nil {
		return
	}
	if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
		logger.Error("Failed to apply leadership change",
			zap.String("topic", p.TopicName),
			zap.Int32("partition", p.ID),
			zap.Error(err))
		return
	}

	logger.Info("Partition leadership moved",
		zap.String("topic", p.TopicName),
		zap.Int32("partition", p.ID),
		zap.String("old_leader", p.Leader),
		zap.String("new_leader", newLeader),
		zap.Int32("epoch", updated.LeaderEpoch))
}

func (b *Broker) producerStateJanitor() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			b.producerState.expireIdle()
			// Reclaim disk for topics deleted via Raft on other brokers:
			// every broker sweeps its local logs against replicated metadata.
			b.cleanupDeletedTopics()
		}
	}
}
