package broker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/zap"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/log"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// This file implements cluster administration operations: topic deletion and
// partition reassignment. Like topic creation, both are routed through Raft so
// every broker observes the same metadata transition; non-controller brokers
// forward to the controller.

// DeleteTopic removes a topic from cluster metadata and cleans up this
// broker's local partition logs for it.
//
// Routing mirrors CreateTopicWithReplication: in standalone mode (no
// consensus leader) the local metadata store is mutated directly; on the Raft
// leader a remove_topic command is applied through consensus; otherwise the
// request is forwarded to the controller over gRPC.
//
// Deleting a topic that does not exist is a no-op (idempotent).
//
// Cleanup semantics: the broker serving this call (and the controller, via
// its gRPC handler) closes and removes its local logs immediately. Other
// brokers observe the metadata removal through Raft but clean their on-disk
// logs up lazily — on their next DeleteTopic-related call or restart — until
// the janitor (cleanupDeletedTopics) is wired into the controller loop by the
// integrator.
//
// Consumer offsets committed for the topic are intentionally left in the
// internal offsets topic: it is compacted, and emitting tombstones for
// deleted topics is the group coordinator's concern.
func (b *Broker) DeleteTopic(topicName string) error {
	if topicName == "" {
		return fmt.Errorf("topic name cannot be empty")
	}
	if topicName == metadata.OffsetsTopicName || topicName == metadata.TxnTopicName {
		return fmt.Errorf("cannot delete internal topic %q", metadata.OffsetsTopicName)
	}
	if _, exists := b.metadataStore.GetTopic(topicName); !exists {
		logger.Info("DeleteTopic: topic does not exist, nothing to do",
			zap.String("topic", topicName))
		return nil // idempotent
	}

	// Standalone mode (no consensus or no leader yet): mutate locally.
	if b.consensus == nil || string(b.consensus.GetLeader()) == "" {
		b.metadataStore.RemoveTopic(topicName)
		b.cleanupDeletedTopics()
		return nil
	}

	if !b.consensus.IsLeader() {
		controllerAddr := b.controllerGRPCAddr()
		if controllerAddr == "" {
			return fmt.Errorf("no controller available to delete topic %s", topicName)
		}
		if err := b.deleteTopicOnController(controllerAddr, topicName); err != nil {
			return err
		}
		// The remove_topic command propagates to this broker's FSM
		// asynchronously; this sweep is best-effort and any leftovers are
		// removed on a later sweep.
		b.cleanupDeletedTopics()
		return nil
	}

	cmd, err := metadata.NewCommand("remove_topic", &metadata.Topic{Name: topicName})
	if err != nil {
		return err
	}
	if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
		return fmt.Errorf("failed to replicate topic deletion: %w", err)
	}
	logger.Info("Deleted topic", zap.String("topic", topicName))
	b.cleanupDeletedTopics()
	return nil
}

// deleteTopicOnController forwards a DeleteTopic request to the controller's
// gRPC endpoint. The controller-side handler never re-forwards (it returns
// "not the controller" instead), so forwarding cannot loop.
func (b *Broker) deleteTopicOnController(controllerAddr, topicName string) error {
	cli, err := b.replicationManager.brokerClient.client(controllerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to controller: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cli.DeleteTopic(ctx, &gofkav1.DeleteTopicRequest{TopicName: topicName})
	if err != nil {
		return fmt.Errorf("delete topic RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("delete topic failed: %s", resp.Error)
	}
	return nil
}

// cleanupDeletedTopics scans this broker's open partition logs for topics
// that no longer exist in replicated metadata, closes those logs, drops them
// from the in-memory map, and removes the topic's directory under the
// broker's log dir.
//
// It is called reactively from DeleteTopic and its gRPC handler today; the
// integrator is expected to also wire it into the controller loop as a
// periodic janitor so brokers that never serve an admin request still
// reclaim disk space after a remote deletion.
func (b *Broker) cleanupDeletedTopics() {
	exists := func(topic string) bool {
		_, ok := b.metadataStore.GetTopic(topic)
		return ok
	}

	type doomed struct {
		key   string
		topic string
		l     *log.Log
	}
	var victims []doomed

	b.mu.Lock()
	for key, l := range b.logs {
		// Keys are logKey(topic, partition) = "topic-partition"; recover the
		// topic by stripping the trailing "-<digits>" partition suffix. Keep
		// the log if either the recovered topic or the raw key names a live
		// topic (conservative on ambiguous dashed names).
		topic, ok := topicFromLogKey(key)
		if !ok {
			continue
		}
		// Never sweep the internal offsets topic: in legacy/standalone mode
		// its logs can exist without topic metadata.
		if topic == metadata.OffsetsTopicName {
			continue
		}
		if exists(topic) || exists(key) {
			continue
		}
		victims = append(victims, doomed{key: key, topic: topic, l: l})
		delete(b.logs, key)
	}
	b.mu.Unlock()

	removedDirs := make(map[string]bool)
	for _, v := range victims {
		if err := v.l.Close(); err != nil {
			logger.Warn("Failed to close log for deleted topic",
				zap.String("topic", v.topic), zap.Error(err))
		}
		if !removedDirs[v.topic] {
			removedDirs[v.topic] = true
			dir := filepath.Join(b.logDir, v.topic)
			if err := os.RemoveAll(dir); err != nil {
				logger.Warn("Failed to remove log directory for deleted topic",
					zap.String("dir", dir), zap.Error(err))
			} else {
				logger.Info("Removed local data for deleted topic",
					zap.String("topic", v.topic), zap.String("dir", dir))
			}
		}
	}
}

// topicFromLogKey recovers the topic name from a logs-map key of the form
// "topic-partition" (see logKey). Returns false if the key has no numeric
// partition suffix.
func topicFromLogKey(key string) (string, bool) {
	i := strings.LastIndex(key, "-")
	if i <= 0 || i == len(key)-1 {
		return "", false
	}
	for _, c := range key[i+1:] {
		if c < '0' || c > '9' {
			return "", false
		}
	}
	return key[:i], true
}

// ReassignPartition changes the replica set of a single partition.
//
// The new assignment is validated against current metadata, then applied as
// an update_partition command on the Raft leader (non-leaders forward to the
// controller). The leader is kept if it remains a member of the new replica
// set; otherwise leadership moves to newReplicas[0] and the leader epoch is
// bumped to fence the old leader. The ISR is intersected with the new
// replica set (the leader is always included).
//
// New followers begin replicating via the existing Reconcile loop; brokers
// removed from the replica set drop their in-memory replication state on
// their next Reconcile, but their on-disk logs for the partition linger
// until cleaned up manually (or by a future janitor).
func (b *Broker) ReassignPartition(topic string, partition int32, newReplicas []string) error {
	if len(newReplicas) == 0 {
		return fmt.Errorf("new replica set cannot be empty")
	}
	seen := make(map[string]bool, len(newReplicas))
	for _, r := range newReplicas {
		if r == "" {
			return fmt.Errorf("replica ID cannot be empty")
		}
		if seen[r] {
			return fmt.Errorf("duplicate replica %q in new replica set", r)
		}
		seen[r] = true
	}
	if _, ok := b.metadataStore.GetTopic(topic); !ok {
		return fmt.Errorf("topic %q does not exist", topic)
	}
	old, ok := b.metadataStore.GetPartition(topic, partition)
	if !ok {
		return fmt.Errorf("partition %d of topic %q does not exist", partition, topic)
	}
	for _, r := range newReplicas {
		if _, ok := b.metadataStore.GetBroker(r); !ok {
			return fmt.Errorf("broker %q is not registered in the cluster", r)
		}
	}

	// Reassignment must be decided by the controller so the epoch bump and
	// replica set change are serialized through Raft.
	if b.consensus != nil && string(b.consensus.GetLeader()) != "" && !b.consensus.IsLeader() {
		controllerAddr := b.controllerGRPCAddr()
		if controllerAddr == "" {
			return fmt.Errorf("no controller available to reassign %s-%d", topic, partition)
		}
		return b.reassignPartitionOnController(controllerAddr, topic, partition, newReplicas)
	}

	updated := buildReassignedPartition(old, newReplicas)

	// Standalone mode: mutate the local store directly.
	if b.consensus == nil || string(b.consensus.GetLeader()) == "" {
		b.metadataStore.UpdatePartition(updated)
		b.replicationManager.Reconcile()
		return nil
	}

	cmd, err := metadata.NewCommand("update_partition", updated)
	if err != nil {
		return err
	}
	if err := b.consensus.Apply(cmd.ToBytes()); err != nil {
		return fmt.Errorf("failed to replicate partition reassignment: %w", err)
	}
	logger.Info("Reassigned partition",
		zap.String("topic", topic),
		zap.Int32("partition", partition),
		zap.Strings("replicas", newReplicas),
		zap.String("leader", updated.Leader),
		zap.Int32("leader_epoch", updated.LeaderEpoch))
	b.replicationManager.Reconcile()
	return nil
}

// buildReassignedPartition computes the post-reassignment partition record:
// the leader is retained if still a replica (epoch unchanged), otherwise
// newReplicas[0] takes over with a bumped epoch; the ISR is the old ISR
// intersected with the new replicas, always including the leader.
func buildReassignedPartition(old *metadata.Partition, newReplicas []string) *metadata.Partition {
	member := make(map[string]bool, len(newReplicas))
	for _, r := range newReplicas {
		member[r] = true
	}

	leader := old.Leader
	epoch := old.LeaderEpoch
	if !member[leader] {
		leader = newReplicas[0]
		epoch++ // fence the removed leader
	}

	isr := make([]string, 0, len(newReplicas))
	leaderInISR := false
	for _, r := range old.ISR {
		if member[r] {
			isr = append(isr, r)
			if r == leader {
				leaderInISR = true
			}
		}
	}
	if !leaderInISR {
		isr = append(isr, leader)
	}

	return &metadata.Partition{
		TopicName:   old.TopicName,
		ID:          old.ID,
		Leader:      leader,
		Replicas:    append([]string(nil), newReplicas...),
		LeaderEpoch: epoch,
		ISR:         isr,
	}
}

// reassignPartitionOnController forwards a reassignment to the controller's
// gRPC endpoint. The controller-side handler never re-forwards.
func (b *Broker) reassignPartitionOnController(controllerAddr, topic string, partition int32, replicas []string) error {
	cli, err := b.replicationManager.brokerClient.client(controllerAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to controller: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := cli.ReassignPartition(ctx, &gofkav1.ReassignPartitionRequest{
		Topic:     topic,
		Partition: partition,
		Replicas:  replicas,
	})
	if err != nil {
		return fmt.Errorf("reassign partition RPC failed: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("reassign partition failed: %s", resp.Error)
	}
	return nil
}
