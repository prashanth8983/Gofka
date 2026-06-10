package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/network/protocol"
)

// ErrRebalanceInProgress is the message prefix used by heartbeat responses to
// tell a member that the group is rebalancing (or that the member's generation
// is stale) and it must re-join/re-sync. Clients match on this prefix; do not
// change it without updating pkg/client.
const ErrRebalanceInProgress = "rebalance in progress"

// ConsumerGroupCoordinator manages consumer groups and their partition assignments
type ConsumerGroupCoordinator struct {
	mu     sync.RWMutex
	broker *Broker
	ctx    context.Context
	cancel context.CancelFunc

	// Group state
	groups      map[string]*ConsumerGroup
	members     map[string]*ConsumerMember      // memberID -> member
	assignments map[string]*PartitionAssignment // groupID -> assignment

	// Sticky assignment cache for maintaining previous assignments.
	// Guarded by prevMu (a leaf lock — never acquire c.mu or group.mu while
	// holding it) because it is read/written from rebalance paths that hold
	// only group.mu as well as from persistence paths that hold c.mu.
	prevMu              sync.Mutex
	previousAssignments map[string]map[string][]int32 // groupID -> memberID -> partitions

	// Persistence
	stateDir        string
	persistInterval time.Duration
	lastPersist     time.Time

	// Configuration
	rebalanceTimeout  time.Duration
	sessionTimeout    time.Duration
	heartbeatInterval time.Duration
}

// ConsumerGroup represents a consumer group
type ConsumerGroup struct {
	mu            sync.RWMutex
	GroupID       string
	Protocol      string // "range", "roundrobin", "sticky"
	Members       map[string]*ConsumerMember
	Assignments   map[string][]int32 // memberID -> partitionIDs
	Generation    int32
	LeaderID      string
	State         string // "stable", "preparing_rebalance", "completing_rebalance"
	LastRebalance time.Time
}

// ConsumerMember represents a consumer in a group
type ConsumerMember struct {
	mu             sync.RWMutex
	MemberID       string
	GroupID        string
	ClientID       string
	ClientHost     string
	SessionTimeout int32
	Protocol       string
	Subscriptions  []string // topics
	LastHeartbeat  time.Time
	IsActive       bool

	// Static membership support
	StaticMemberID string    // If set, member maintains ID across restarts
	JoinTime       time.Time // When member first joined
}

// PartitionAssignment represents partition assignments for a group
type PartitionAssignment struct {
	mu          sync.RWMutex
	GroupID     string
	Generation  int32
	Assignments map[string][]int32 // memberID -> partitionIDs
	LastUpdate  time.Time
}

// NewConsumerGroupCoordinator creates a new ConsumerGroupCoordinator
func NewConsumerGroupCoordinator(broker *Broker) *ConsumerGroupCoordinator {
	ctx, cancel := context.WithCancel(context.Background())

	// Use broker's log directory for state storage
	stateDir := filepath.Join(broker.logDir, "consumer-groups")

	return &ConsumerGroupCoordinator{
		broker:              broker,
		ctx:                 ctx,
		cancel:              cancel,
		groups:              make(map[string]*ConsumerGroup),
		members:             make(map[string]*ConsumerMember),
		assignments:         make(map[string]*PartitionAssignment),
		previousAssignments: make(map[string]map[string][]int32),
		stateDir:            stateDir,
		persistInterval:     30 * time.Second, // Persist every 30 seconds
		lastPersist:         time.Now(),
		rebalanceTimeout:    60 * time.Second,
		sessionTimeout:      30 * time.Second,
		heartbeatInterval:   3 * time.Second,
	}
}

// Start starts the consumer group coordinator
func (c *ConsumerGroupCoordinator) Start() error {
	// Create state directory if it doesn't exist
	if err := os.MkdirAll(c.stateDir, 0755); err != nil {
		return fmt.Errorf("failed to create state directory: %w", err)
	}

	// Load existing state from disk
	if err := c.loadState(); err != nil {
		// Log error but don't fail - state will be rebuilt from scratch
		logger.Warn("Failed to load consumer group state", zap.Error(err))
	}

	// Start heartbeat monitoring
	go c.monitorHeartbeats()

	// Start rebalancing monitoring
	go c.monitorRebalancing()

	// Start periodic state persistence
	go c.periodicPersist()

	return nil
}

// Stop stops the consumer group coordinator
func (c *ConsumerGroupCoordinator) Stop() error {
	c.cancel()

	// Persist state one final time before stopping
	if err := c.persistState(); err != nil {
		logger.Warn("Failed to persist consumer group state on shutdown", zap.Error(err))
	}

	return nil
}

// JoinGroup handles a consumer joining a group. If another broker is the
// group's coordinator (leader of its offsets partition), the request is
// proxied there so the group is managed by exactly one broker regardless of
// which broker the client connected to.
//
// NOTE: group MEMBERSHIP stays in coordinator memory only — clients re-join
// after a coordinator failover; only committed offsets are replicated.
func (c *ConsumerGroupCoordinator) JoinGroup(groupID, memberID, clientID, clientHost string, sessionTimeout int32, subscriptions []string) (protocol.ConsumerGroupInterface, error) {
	proxy, addr, err := c.broker.coordinatorRoute(groupID)
	if err != nil {
		return nil, err
	}
	if proxy {
		return c.proxyJoinGroup(addr, groupID, memberID, clientID, clientHost, sessionTimeout, subscriptions)
	}
	return c.joinGroupInternal(groupID, memberID, clientID, clientHost, "", sessionTimeout, subscriptions)
}

// JoinGroupWithStatic handles a consumer joining a group with static
// membership. When proxied, the static member ID is not carried over the
// inter-broker RPC (the gRPC JoinGroup message has no field for it), so a
// proxied static join degrades to a dynamic join on the coordinator.
func (c *ConsumerGroupCoordinator) JoinGroupWithStatic(groupID, memberID, clientID, clientHost, staticMemberID string, sessionTimeout int32, subscriptions []string) (protocol.ConsumerGroupInterface, error) {
	proxy, addr, err := c.broker.coordinatorRoute(groupID)
	if err != nil {
		return nil, err
	}
	if proxy {
		return c.proxyJoinGroup(addr, groupID, memberID, clientID, clientHost, sessionTimeout, subscriptions)
	}
	return c.joinGroupInternal(groupID, memberID, clientID, clientHost, staticMemberID, sessionTimeout, subscriptions)
}

// proxyJoinGroup forwards a join to the group's coordinator and adapts the
// response for the local network layer.
func (c *ConsumerGroupCoordinator) proxyJoinGroup(grpcAddr, groupID, memberID, clientID, clientHost string, sessionTimeout int32, subscriptions []string) (protocol.ConsumerGroupInterface, error) {
	resp, err := c.broker.replicationManager.brokerClient.JoinGroupOnBroker(grpcAddr, &gofkav1.JoinGroupRequest{
		GroupId:        groupID,
		MemberId:       memberID,
		ClientId:       clientID,
		ClientHost:     clientHost,
		SessionTimeout: sessionTimeout,
		Subscriptions:  subscriptions,
	})
	if err != nil {
		return nil, err
	}
	return &proxiedGroupResult{
		groupID:    resp.GroupId,
		generation: resp.Generation,
		leaderID:   resp.LeaderId,
		memberID:   memberID,
	}, nil
}

// joinGroupInternal is the internal implementation for joining a group
func (c *ConsumerGroupCoordinator) joinGroupInternal(groupID, memberID, clientID, clientHost, staticMemberID string, sessionTimeout int32, subscriptions []string) (protocol.ConsumerGroupInterface, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Create or get the group
	group, exists := c.groups[groupID]
	if !exists {
		group = &ConsumerGroup{
			GroupID:       groupID,
			Protocol:      "sticky", // Default to sticky for better performance
			Members:       make(map[string]*ConsumerMember),
			Assignments:   make(map[string][]int32),
			Generation:    0,
			State:         "stable",
			LastRebalance: time.Now(),
		}
		c.groups[groupID] = group
	}

	// Handle static membership
	if staticMemberID != "" {
		// Check if this static member already exists
		for existingMemberID, existingMember := range c.members {
			if existingMember.StaticMemberID == staticMemberID && existingMember.GroupID == groupID {
				group.mu.Lock()
				// Found existing static member, update it
				if existingMemberID != memberID {
					// Remove old member ID
					delete(c.members, existingMemberID)
					delete(group.Members, existingMemberID)
				}

				// Update member info but keep the join time
				existingMember.mu.Lock()
				existingMember.MemberID = memberID
				existingMember.ClientID = clientID
				existingMember.ClientHost = clientHost
				existingMember.SessionTimeout = sessionTimeout
				existingMember.Subscriptions = subscriptions
				existingMember.LastHeartbeat = time.Now()
				existingMember.IsActive = true
				existingMember.mu.Unlock()

				// Add with new member ID
				c.members[memberID] = existingMember
				group.Members[memberID] = existingMember

				// If this is the only member, make them the leader
				if len(group.Members) == 1 {
					group.LeaderID = memberID
				}
				group.mu.Unlock()

				// No rebalancing needed for static member rejoin
				return group, nil
			}
		}
	}

	// Create new member
	now := time.Now()
	member := &ConsumerMember{
		MemberID:       memberID,
		GroupID:        groupID,
		ClientID:       clientID,
		ClientHost:     clientHost,
		SessionTimeout: sessionTimeout,
		Protocol:       group.Protocol,
		Subscriptions:  subscriptions,
		LastHeartbeat:  now,
		IsActive:       true,
		StaticMemberID: staticMemberID,
		JoinTime:       now,
	}

	c.members[memberID] = member

	group.mu.Lock()
	group.Members[memberID] = member

	// If this is the first member, make them the leader
	if len(group.Members) == 1 {
		group.LeaderID = memberID
	}

	// Trigger rebalancing if needed (not for static member rejoin)
	if group.State == "stable" {
		group.State = "preparing_rebalance"
		group.Generation++
		group.LastRebalance = time.Now()
	}
	group.mu.Unlock()

	return group, nil
}

// LeaveGroup handles a consumer leaving a group, proxying to the group's
// coordinator when this broker does not own the group.
func (c *ConsumerGroupCoordinator) LeaveGroup(groupID, memberID string) error {
	proxy, addr, err := c.broker.coordinatorRoute(groupID)
	if err != nil {
		return err
	}
	if proxy {
		return c.broker.replicationManager.brokerClient.LeaveGroupOnBroker(addr, groupID, memberID)
	}
	return c.leaveGroupLocal(groupID, memberID)
}

// leaveGroupLocal removes a member from a group on this broker (no proxying).
func (c *ConsumerGroupCoordinator) leaveGroupLocal(groupID, memberID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	group, exists := c.groups[groupID]
	if !exists {
		return fmt.Errorf("group %s not found", groupID)
	}

	delete(c.members, memberID)

	group.mu.Lock()
	defer group.mu.Unlock()

	// Remove member from group
	delete(group.Members, memberID)

	// If group is empty, remove it (including its sticky cache — the group's
	// lifetime is over).
	if len(group.Members) == 0 {
		delete(c.groups, groupID)
		delete(c.assignments, groupID)
		c.prevMu.Lock()
		delete(c.previousAssignments, groupID)
		c.prevMu.Unlock()
		return nil
	}

	// If the leader left, assign a new leader (deterministically).
	if group.LeaderID == memberID {
		memberIDs := make([]string, 0, len(group.Members))
		for id := range group.Members {
			memberIDs = append(memberIDs, id)
		}
		sort.Strings(memberIDs)
		group.LeaderID = memberIDs[0]
	}

	// Trigger rebalancing
	group.State = "preparing_rebalance"
	group.Generation++
	group.LastRebalance = time.Now()

	return nil
}

// SyncGroup handles partition assignment synchronization, proxying to the
// group's coordinator when this broker does not own the group.
func (c *ConsumerGroupCoordinator) SyncGroup(groupID, memberID string, generation int32) (protocol.ConsumerGroupInterface, error) {
	proxy, addr, err := c.broker.coordinatorRoute(groupID)
	if err != nil {
		return nil, err
	}
	if proxy {
		resp, err := c.broker.replicationManager.brokerClient.SyncGroupOnBroker(addr, groupID, memberID, generation)
		if err != nil {
			return nil, err
		}
		return &proxiedGroupResult{
			groupID:    groupID,
			generation: resp.Generation,
			memberID:   memberID,
			partitions: resp.AssignedPartitions,
		}, nil
	}
	return c.syncGroupLocal(groupID, memberID, generation)
}

// syncGroupLocal performs assignment synchronization on this broker. The
// generation check and the rebalance run under one critical section so a
// concurrent rebalance cannot slip between check and act.
func (c *ConsumerGroupCoordinator) syncGroupLocal(groupID, memberID string, generation int32) (protocol.ConsumerGroupInterface, error) {
	c.mu.RLock()
	group, exists := c.groups[groupID]
	c.mu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("group %s not found", groupID)
	}

	group.mu.Lock()
	if group.Generation != generation {
		gen := group.Generation
		group.mu.Unlock()
		return nil, fmt.Errorf("generation mismatch: expected %d, got %d", gen, generation)
	}
	if group.State != "stable" {
		if err := c.rebalanceLocked(group); err != nil {
			group.mu.Unlock()
			return nil, fmt.Errorf("failed to perform rebalancing: %w", err)
		}
	}
	gen := group.Generation
	assignments := make(map[string][]int32, len(group.Assignments))
	for id, parts := range group.Assignments {
		assignments[id] = append([]int32(nil), parts...)
	}
	group.mu.Unlock()

	// Record the assignment snapshot outside group.mu to keep the lock
	// order strictly coordinator → group.
	c.mu.Lock()
	c.assignments[groupID] = &PartitionAssignment{
		GroupID:     groupID,
		Generation:  gen,
		Assignments: assignments,
		LastUpdate:  time.Now(),
	}
	c.mu.Unlock()

	return group, nil
}

// Heartbeat handles consumer heartbeats, proxying to the group's coordinator
// when this broker does not own the group.
func (c *ConsumerGroupCoordinator) Heartbeat(groupID, memberID string, generation int32) error {
	proxy, addr, err := c.broker.coordinatorRoute(groupID)
	if err != nil {
		return err
	}
	if proxy {
		return c.broker.replicationManager.brokerClient.HeartbeatOnBroker(addr, groupID, memberID, generation)
	}
	return c.heartbeatLocal(groupID, memberID, generation)
}

// heartbeatLocal records a member heartbeat on this broker (no proxying).
//
// Rebalance signaling contract: when the group is not stable, or the member's
// generation does not match the group's, the returned error text starts with
// ErrRebalanceInProgress ("rebalance in progress"). Clients use that prefix to
// trigger an incremental re-join. The member's liveness is still recorded in
// both cases — a member that is busy re-syncing must not be expelled.
func (c *ConsumerGroupCoordinator) heartbeatLocal(groupID, memberID string, generation int32) error {
	c.mu.RLock()
	group, exists := c.groups[groupID]
	c.mu.RUnlock()

	if !exists {
		return fmt.Errorf("group %s not found", groupID)
	}

	group.mu.RLock()
	groupGen := group.Generation
	state := group.State
	member, memberExists := group.Members[memberID]
	group.mu.RUnlock()

	if !memberExists {
		return fmt.Errorf("member %s not found in group %s", memberID, groupID)
	}

	// Record liveness first: the member is alive even if it must re-sync.
	member.mu.Lock()
	member.LastHeartbeat = time.Now()
	member.IsActive = true
	member.mu.Unlock()

	if groupGen != generation {
		return fmt.Errorf("%s: generation mismatch: expected %d, got %d", ErrRebalanceInProgress, groupGen, generation)
	}
	if state != "stable" {
		// Current-generation members must also learn about an in-flight
		// rebalance so every member re-syncs promptly.
		return fmt.Errorf("%s: group %s is rebalancing (generation %d)", ErrRebalanceInProgress, groupID, groupGen)
	}

	return nil
}

// performRebalancing performs partition assignment for a group.
func (c *ConsumerGroupCoordinator) performRebalancing(group *ConsumerGroup) error {
	group.mu.Lock()
	err := c.rebalanceLocked(group)
	gen := group.Generation
	assignments := make(map[string][]int32, len(group.Assignments))
	for id, parts := range group.Assignments {
		assignments[id] = append([]int32(nil), parts...)
	}
	group.mu.Unlock()
	if err != nil {
		return err
	}

	c.mu.Lock()
	c.assignments[group.GroupID] = &PartitionAssignment{
		GroupID:     group.GroupID,
		Generation:  gen,
		Assignments: assignments,
		LastUpdate:  time.Now(),
	}
	c.mu.Unlock()

	return nil
}

// rebalanceLocked computes and installs new partition assignments. Caller
// must hold group.mu; this function never takes c.mu (lock order is always
// coordinator → group).
func (c *ConsumerGroupCoordinator) rebalanceLocked(group *ConsumerGroup) error {
	// Get all topics that members are subscribed to
	topicSet := make(map[string]bool)
	for _, member := range group.Members {
		for _, topic := range member.Subscriptions {
			topicSet[topic] = true
		}
	}

	// Get partitions for each topic
	topicPartitions := make(map[string][]int32)
	for topic := range topicSet {
		partitions := c.broker.GetPartitions(topic)
		if partitions != nil {
			partitionIDs := make([]int32, 0, len(partitions))
			for _, partition := range partitions {
				partitionIDs = append(partitionIDs, partition.ID)
			}
			topicPartitions[topic] = partitionIDs
		}
	}

	// Perform partition assignment based on protocol
	var assignments map[string][]int32
	switch group.Protocol {
	case "range":
		assignments = c.assignPartitionsRange(group.Members, topicPartitions)
	case "roundrobin":
		assignments = c.assignPartitionsRoundRobin(group.Members, topicPartitions)
	case "sticky":
		// Seed the sticky cache from the group's CURRENT assignments — they
		// are authoritative (they survive coordinator restarts via the
		// persisted group state) whereas the cache may be empty or stale.
		c.seedPreviousAssignments(group)
		assignments = c.assignPartitionsSticky(group.Members, topicPartitions)
	default:
		assignments = c.assignPartitionsRange(group.Members, topicPartitions)
	}

	group.Assignments = assignments
	group.State = "stable"
	group.LastRebalance = time.Now()
	return nil
}

// sortedTopics returns topic names in deterministic order so assignments do
// not jitter across rebalances due to map iteration order.
func sortedTopics(topicPartitions map[string][]int32) []string {
	topics := make([]string, 0, len(topicPartitions))
	for topic := range topicPartitions {
		topics = append(topics, topic)
	}
	sort.Strings(topics)
	return topics
}

// assignPartitionsRange assigns partitions using range-based strategy
func (c *ConsumerGroupCoordinator) assignPartitionsRange(members map[string]*ConsumerMember, topicPartitions map[string][]int32) map[string][]int32 {
	assignments := make(map[string][]int32)
	memberIDs := make([]string, 0, len(members))
	for memberID := range members {
		memberIDs = append(memberIDs, memberID)
		assignments[memberID] = make([]int32, 0)
	}

	if len(memberIDs) == 0 {
		return assignments
	}

	// Deterministic order: same members + same partitions => same assignment.
	sort.Strings(memberIDs)

	for _, topic := range sortedTopics(topicPartitions) {
		partitions := topicPartitions[topic]
		partitionsPerMember := len(partitions) / len(memberIDs)
		extraPartitions := len(partitions) % len(memberIDs)

		partitionIndex := 0
		for i, memberID := range memberIDs {
			start := partitionIndex
			end := start + partitionsPerMember
			if i < extraPartitions {
				end++
			}

			if start < len(partitions) {
				assignments[memberID] = append(assignments[memberID], partitions[start:end]...)
			}
			partitionIndex = end
		}
	}

	return assignments
}

// assignPartitionsRoundRobin assigns partitions using round-robin strategy
func (c *ConsumerGroupCoordinator) assignPartitionsRoundRobin(members map[string]*ConsumerMember, topicPartitions map[string][]int32) map[string][]int32 {
	assignments := make(map[string][]int32)
	memberIDs := make([]string, 0, len(members))
	for memberID := range members {
		memberIDs = append(memberIDs, memberID)
		assignments[memberID] = make([]int32, 0)
	}

	if len(memberIDs) == 0 {
		return assignments
	}

	sort.Strings(memberIDs)

	memberIndex := 0
	for _, topic := range sortedTopics(topicPartitions) {
		for _, partitionID := range topicPartitions[topic] {
			memberID := memberIDs[memberIndex%len(memberIDs)]
			assignments[memberID] = append(assignments[memberID], partitionID)
			memberIndex++
		}
	}

	return assignments
}

// seedPreviousAssignments copies the group's current (authoritative)
// assignments into the sticky cache so a subsequent sticky rebalance retains
// them even if the in-memory cache was lost (e.g. coordinator restart).
// Caller must hold group.mu; only the leaf prevMu is taken here.
func (c *ConsumerGroupCoordinator) seedPreviousAssignments(group *ConsumerGroup) {
	if len(group.Assignments) == 0 {
		return
	}
	seed := make(map[string][]int32, len(group.Assignments))
	for memberID, parts := range group.Assignments {
		seed[memberID] = append([]int32(nil), parts...)
	}
	c.prevMu.Lock()
	c.previousAssignments[group.GroupID] = seed
	c.prevMu.Unlock()
}

// assignPartitionsSticky is the cooperative assignor: each surviving member
// keeps as many of its previous partitions as possible, unowned partitions go
// to the least-loaded members, and a final balancing pass guarantees that
// member partition counts differ by at most 1 — stealing from the most-loaded
// members and preferring to move partitions that were NOT in the rich
// member's previous set (so sticky-retained partitions stay put).
// All iteration orders are sorted, so the result is deterministic.
func (c *ConsumerGroupCoordinator) assignPartitionsSticky(members map[string]*ConsumerMember, topicPartitions map[string][]int32) map[string][]int32 {
	assignments := make(map[string][]int32)

	memberIDs := make([]string, 0, len(members))
	for memberID := range members {
		memberIDs = append(memberIDs, memberID)
		assignments[memberID] = make([]int32, 0)
	}
	sort.Strings(memberIDs)

	// Collect all partitions in deterministic (sorted-topic, then sorted-ID)
	// order.
	allPartitions := make([]int32, 0)
	for _, topic := range sortedTopics(topicPartitions) {
		allPartitions = append(allPartitions, topicPartitions[topic]...)
	}
	sort.Slice(allPartitions, func(i, j int) bool { return allPartitions[i] < allPartitions[j] })

	if len(allPartitions) == 0 || len(members) == 0 {
		return assignments
	}
	partitionExists := make(map[int32]bool, len(allPartitions))
	for _, p := range allPartitions {
		partitionExists[p] = true
	}

	// Get the group ID from any member (they should all be in the same group)
	var groupID string
	for _, member := range members {
		groupID = member.GroupID
		break
	}

	// Snapshot previous assignments for this group (per-member sets).
	prevSets := make(map[string]map[int32]bool, len(members))
	c.prevMu.Lock()
	for memberID, prevPartitions := range c.previousAssignments[groupID] {
		set := make(map[int32]bool, len(prevPartitions))
		for _, p := range prevPartitions {
			set[p] = true
		}
		prevSets[memberID] = set
	}
	c.prevMu.Unlock()

	// First pass: surviving members keep the partitions they already own
	// (deterministically: walk members and partitions in sorted order).
	taken := make(map[int32]bool, len(allPartitions))
	for _, memberID := range memberIDs {
		prev := prevSets[memberID]
		if len(prev) == 0 {
			continue
		}
		for _, p := range allPartitions {
			if prev[p] && partitionExists[p] && !taken[p] {
				assignments[memberID] = append(assignments[memberID], p)
				taken[p] = true
			}
		}
	}

	// Second pass: hand each unowned partition to the currently least-loaded
	// member (ties broken by member ID).
	leastLoaded := func() string {
		best := memberIDs[0]
		for _, id := range memberIDs[1:] {
			if len(assignments[id]) < len(assignments[best]) {
				best = id
			}
		}
		return best
	}
	for _, p := range allPartitions {
		if !taken[p] {
			id := leastLoaded()
			assignments[id] = append(assignments[id], p)
			taken[p] = true
		}
	}

	// Third pass: enforce balance (max-min ≤ 1) by stealing from the most
	// loaded member, preferring partitions outside its previous set.
	mostLoaded := func() string {
		best := memberIDs[0]
		for _, id := range memberIDs[1:] {
			if len(assignments[id]) > len(assignments[best]) {
				best = id
			}
		}
		return best
	}
	for {
		rich, poor := mostLoaded(), leastLoaded()
		if len(assignments[rich])-len(assignments[poor]) <= 1 {
			break
		}
		// Pick the partition to move: prefer ones NOT previously owned by the
		// rich member; deterministic — highest partition ID among candidates.
		richParts := assignments[rich]
		sort.Slice(richParts, func(i, j int) bool { return richParts[i] < richParts[j] })
		moveIdx := -1
		for i := len(richParts) - 1; i >= 0; i-- {
			if !prevSets[rich][richParts[i]] {
				moveIdx = i
				break
			}
		}
		if moveIdx == -1 {
			moveIdx = len(richParts) - 1 // all were previously owned; move the last
		}
		moved := richParts[moveIdx]
		assignments[rich] = append(richParts[:moveIdx], richParts[moveIdx+1:]...)
		assignments[poor] = append(assignments[poor], moved)
	}

	// Sort every member's partition list for deterministic output.
	for _, memberID := range memberIDs {
		parts := assignments[memberID]
		sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
		assignments[memberID] = parts
	}

	// Update previous assignments cache for next rebalance (deep copy so
	// later mutations of the returned map cannot corrupt the cache).
	cached := make(map[string][]int32, len(assignments))
	for memberID, parts := range assignments {
		cached[memberID] = append([]int32(nil), parts...)
	}
	c.prevMu.Lock()
	c.previousAssignments[groupID] = cached
	c.prevMu.Unlock()

	return assignments
}

// monitorHeartbeats monitors member heartbeats and removes inactive members
func (c *ConsumerGroupCoordinator) monitorHeartbeats() {
	ticker := time.NewTicker(c.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.checkMemberHealth()
		}
	}
}

// checkMemberHealth checks member health and removes inactive ones
func (c *ConsumerGroupCoordinator) checkMemberHealth() {
	c.mu.RLock()
	members := make([]*ConsumerMember, 0, len(c.members))
	for _, member := range c.members {
		members = append(members, member)
	}
	c.mu.RUnlock()

	now := time.Now()
	for _, member := range members {
		member.mu.RLock()
		lastHeartbeat := member.LastHeartbeat
		sessionTimeout := time.Duration(member.SessionTimeout) * time.Millisecond
		member.mu.RUnlock()

		if now.Sub(lastHeartbeat) > sessionTimeout {
			// Member is inactive, remove it. Expiry is strictly a local
			// concern (members only live on their coordinator), so bypass
			// coordinator routing.
			c.leaveGroupLocal(member.GroupID, member.MemberID)
		}
	}
}

// monitorRebalancing monitors rebalancing state and completes it when ready
func (c *ConsumerGroupCoordinator) monitorRebalancing() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			c.checkRebalancingState()
		}
	}
}

// checkRebalancingState checks if rebalancing can be completed
func (c *ConsumerGroupCoordinator) checkRebalancingState() {
	c.mu.RLock()
	groups := make([]*ConsumerGroup, 0, len(c.groups))
	for _, group := range c.groups {
		groups = append(groups, group)
	}
	c.mu.RUnlock()

	for _, group := range groups {
		group.mu.RLock()
		state := group.State
		lastRebalance := group.LastRebalance
		group.mu.RUnlock()

		if state == "preparing_rebalance" && time.Since(lastRebalance) > c.rebalanceTimeout {
			// Rebalance window expired without every member syncing —
			// compute assignments with the members we have rather than
			// silently flipping back to stable with stale assignments.
			if err := c.performRebalancing(group); err != nil {
				logger.Warn("Timed-out rebalance failed",
					zap.String("group", group.GroupID),
					zap.Error(err))
			}
		}
	}
}

// GetGroup returns a consumer group by ID (implements protocol.ConsumerGroupCoordinatorInterface)
func (c *ConsumerGroupCoordinator) GetGroup(groupID string) (protocol.ConsumerGroupInterface, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	group, exists := c.groups[groupID]
	if !exists {
		return nil, fmt.Errorf("group %s not found", groupID)
	}

	return group, nil
}

// GetGroupInternal returns a consumer group by ID (internal method returning concrete type)
func (c *ConsumerGroupCoordinator) GetGroupInternal(groupID string) (*ConsumerGroup, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	group, exists := c.groups[groupID]
	if !exists {
		return nil, fmt.Errorf("group %s not found", groupID)
	}

	return group, nil
}

// ListGroups returns all consumer group IDs (implements protocol.ConsumerGroupCoordinatorInterface)
func (c *ConsumerGroupCoordinator) ListGroups() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	groupIDs := make([]string, 0, len(c.groups))
	for groupID := range c.groups {
		groupIDs = append(groupIDs, groupID)
	}
	return groupIDs
}

// GetMember returns a consumer member by ID
func (c *ConsumerGroupCoordinator) GetMember(memberID string) (*ConsumerMember, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	member, exists := c.members[memberID]
	if !exists {
		return nil, fmt.Errorf("member %s not found", memberID)
	}

	return member, nil
}

// GetAssignment returns partition assignments for a group
func (c *ConsumerGroupCoordinator) GetAssignment(groupID string) (*PartitionAssignment, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	assignment, exists := c.assignments[groupID]
	if !exists {
		return nil, fmt.Errorf("no assignment found for group %s", groupID)
	}

	return assignment, nil
}

// Protocol interface implementation for ConsumerGroup

// GetGroupID returns the group ID
func (g *ConsumerGroup) GetGroupID() string {
	return g.GroupID
}

// GetGeneration returns the generation number
func (g *ConsumerGroup) GetGeneration() int32 {
	return g.Generation
}

// GetLeaderID returns the leader member ID
func (g *ConsumerGroup) GetLeaderID() string {
	return g.LeaderID
}

// GetMembers returns the group members
func (g *ConsumerGroup) GetMembers() map[string]protocol.ConsumerMemberInterface {
	g.mu.RLock()
	defer g.mu.RUnlock()

	result := make(map[string]protocol.ConsumerMemberInterface, len(g.Members))
	for id, member := range g.Members {
		result[id] = member
	}
	return result
}

// GetAssignments returns partition assignments
func (g *ConsumerGroup) GetAssignments() map[string][]int32 {
	g.mu.RLock()
	defer g.mu.RUnlock()

	// Make a copy to avoid race conditions
	result := make(map[string][]int32, len(g.Assignments))
	for memberID, partitions := range g.Assignments {
		result[memberID] = append([]int32{}, partitions...)
	}
	return result
}

// GetProtocol returns the group protocol (e.g., "range", "roundrobin", "sticky")
func (g *ConsumerGroup) GetProtocol() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.Protocol
}

// GetState returns the group state (e.g., "stable", "preparing_rebalance", "completing_rebalance")
func (g *ConsumerGroup) GetState() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.State
}

// Protocol interface implementation for ConsumerMember

// GetMemberID returns the member ID
func (m *ConsumerMember) GetMemberID() string {
	return m.MemberID
}

// GetSubscriptions returns the subscribed topics
func (m *ConsumerMember) GetSubscriptions() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]string{}, m.Subscriptions...)
}

// IsStaticMember returns whether this is a static member
func (m *ConsumerMember) IsStaticMember() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.StaticMemberID != ""
}

// GetStaticMemberID returns the static member ID if set
func (m *ConsumerMember) GetStaticMemberID() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.StaticMemberID
}

// GetClientID returns the client ID
func (m *ConsumerMember) GetClientID() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.ClientID
}

// GetClientHost returns the client host
func (m *ConsumerMember) GetClientHost() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.ClientHost
}

// GroupState represents the persistent state of a consumer group
type GroupState struct {
	GroupID       string                 `json:"group_id"`
	Protocol      string                 `json:"protocol"`
	Generation    int32                  `json:"generation"`
	LeaderID      string                 `json:"leader_id"`
	State         string                 `json:"state"`
	Members       []MemberState          `json:"members"`
	Assignments   map[string][]int32     `json:"assignments"`
	LastRebalance time.Time              `json:"last_rebalance"`
}

// MemberState represents the persistent state of a group member
type MemberState struct {
	MemberID       string    `json:"member_id"`
	ClientID       string    `json:"client_id"`
	ClientHost     string    `json:"client_host"`
	SessionTimeout int32     `json:"session_timeout"`
	Subscriptions  []string  `json:"subscriptions"`
	StaticMemberID string    `json:"static_member_id,omitempty"`
	JoinTime       time.Time `json:"join_time,omitempty"`
}

// persistState saves the current state of all consumer groups to disk
func (c *ConsumerGroupCoordinator) persistState() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for groupID, group := range c.groups {
		if err := c.persistGroup(group); err != nil {
			return fmt.Errorf("failed to persist group %s: %w", groupID, err)
		}
	}

	// Also persist the previous assignments cache
	if err := c.persistPreviousAssignments(); err != nil {
		return fmt.Errorf("failed to persist previous assignments: %w", err)
	}

	c.lastPersist = time.Now()
	return nil
}

// persistGroup saves a single consumer group to disk
func (c *ConsumerGroupCoordinator) persistGroup(group *ConsumerGroup) error {
	group.mu.RLock()
	defer group.mu.RUnlock()

	// Convert to persistent state
	state := GroupState{
		GroupID:       group.GroupID,
		Protocol:      group.Protocol,
		Generation:    group.Generation,
		LeaderID:      group.LeaderID,
		State:         group.State,
		Assignments:   group.Assignments,
		LastRebalance: group.LastRebalance,
		Members:       make([]MemberState, 0, len(group.Members)),
	}

	// Convert members
	for _, member := range group.Members {
		member.mu.RLock()
		state.Members = append(state.Members, MemberState{
			MemberID:       member.MemberID,
			ClientID:       member.ClientID,
			ClientHost:     member.ClientHost,
			SessionTimeout: member.SessionTimeout,
			Subscriptions:  member.Subscriptions,
			StaticMemberID: member.StaticMemberID,
			JoinTime:       member.JoinTime,
		})
		member.mu.RUnlock()
	}

	// Marshal to JSON
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal group state: %w", err)
	}

	// Write to file
	groupFile := filepath.Join(c.stateDir, fmt.Sprintf("%s.json", group.GroupID))
	if err := os.WriteFile(groupFile, data, 0644); err != nil {
		return fmt.Errorf("failed to write group state file: %w", err)
	}

	return nil
}

// persistPreviousAssignments saves the previous assignments cache to disk
func (c *ConsumerGroupCoordinator) persistPreviousAssignments() error {
	c.prevMu.Lock()
	data, err := json.MarshalIndent(c.previousAssignments, "", "  ")
	c.prevMu.Unlock()
	if err != nil {
		return fmt.Errorf("failed to marshal previous assignments: %w", err)
	}

	assignmentsFile := filepath.Join(c.stateDir, "previous_assignments.json")
	if err := os.WriteFile(assignmentsFile, data, 0644); err != nil {
		return fmt.Errorf("failed to write previous assignments file: %w", err)
	}

	return nil
}

// loadState loads consumer group state from disk
func (c *ConsumerGroupCoordinator) loadState() error {
	// Read all JSON files in state directory
	entries, err := os.ReadDir(c.stateDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // No state to load yet
		}
		return fmt.Errorf("failed to read state directory: %w", err)
	}

	// Load previous assignments first
	assignmentsFile := filepath.Join(c.stateDir, "previous_assignments.json")
	if data, err := os.ReadFile(assignmentsFile); err == nil {
		c.prevMu.Lock()
		if err := json.Unmarshal(data, &c.previousAssignments); err != nil {
			logger.Debug("Failed to unmarshal previous assignments", zap.Error(err))
		}
		c.prevMu.Unlock()
	}

	// Load each group
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}

		if entry.Name() == "previous_assignments.json" {
			continue // Already loaded
		}

		groupFile := filepath.Join(c.stateDir, entry.Name())
		data, err := os.ReadFile(groupFile)
		if err != nil {
			logger.Warn("Failed to read group file", zap.String("file", groupFile), zap.Error(err))
			continue
		}

		var state GroupState
		if err := json.Unmarshal(data, &state); err != nil {
			logger.Warn("Failed to unmarshal group file", zap.String("file", groupFile), zap.Error(err))
			continue
		}

		// Recreate the group
		group := &ConsumerGroup{
			GroupID:       state.GroupID,
			Protocol:      state.Protocol,
			Generation:    state.Generation,
			LeaderID:      state.LeaderID,
			State:         "stable", // Always start in stable state after restart
			Assignments:   state.Assignments,
			LastRebalance: state.LastRebalance,
			Members:       make(map[string]*ConsumerMember),
		}

		// Note: Members are not restored as they need to rejoin after restart
		// Only assignments are preserved for sticky behavior

		c.groups[state.GroupID] = group

		// Restore assignments
		if _, exists := c.assignments[state.GroupID]; !exists {
			c.assignments[state.GroupID] = &PartitionAssignment{
				GroupID:     state.GroupID,
				Generation:  state.Generation,
				Assignments: state.Assignments,
				LastUpdate:  time.Now(),
			}
		}
	}

	logger.Info("Loaded consumer groups from disk", zap.Int("count", len(c.groups)))
	return nil
}

// periodicPersist periodically saves state to disk
func (c *ConsumerGroupCoordinator) periodicPersist() {
	ticker := time.NewTicker(c.persistInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			if err := c.persistState(); err != nil {
				logger.Warn("Failed to persist consumer group state", zap.Error(err))
			}
		}
	}
}
