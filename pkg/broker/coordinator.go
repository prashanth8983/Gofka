package broker

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/prashanth8983/gofka/pkg/metadata"
	"github.com/prashanth8983/gofka/pkg/network/protocol"
)

// Coordinator routing.
//
// Every consumer group is owned by exactly one broker — its coordinator — so
// that group membership and committed offsets have a single source of truth
// regardless of which broker a client happens to connect to. The coordinator
// for a group is the leader of partition
// metadata.CoordinatorPartition(groupID, n) of the internal offsets topic
// (metadata.OffsetsTopicName). Offsets are made durable by writing keyed
// records into that partition (acks=all, log-compacted), so they survive
// broker failover: when leadership of an offsets partition moves, the new
// leader replays the partition to rebuild its offset cache.
//
// NOTE on group state: group MEMBERSHIP (members, generations, in-flight
// rebalances) remains in coordinator memory only. On coordinator failover
// clients simply re-join the group (same behavior as a coordinator restart
// before this change); only committed OFFSETS are replicated.

// FindCoordinator resolves the coordinator broker for a consumer group.
//
// If the internal offsets topic does not exist yet (standalone/legacy
// bootstrap), this broker is its own coordinator. Otherwise the coordinator
// is the leader of the group's offsets partition; its client address is
// resolved from cluster metadata.
func (b *Broker) FindCoordinator(groupID string) (coordinatorID string, coordinatorAddr string, err error) {
	topic, ok := b.metadataStore.GetTopic(metadata.OffsetsTopicName)
	if !ok {
		// Offsets topic not provisioned yet — legacy/standalone fallback.
		return b.nodeID, b.addr, nil
	}

	p := metadata.CoordinatorPartition(groupID, topic.NumPartitions)
	partition, ok := b.metadataStore.GetPartition(metadata.OffsetsTopicName, p)
	if !ok || partition.Leader == "" {
		return "", "", fmt.Errorf("no leader known for offsets partition %s-%d (group %s)",
			metadata.OffsetsTopicName, p, groupID)
	}

	broker, ok := b.metadataStore.GetBroker(partition.Leader)
	if !ok {
		return "", "", fmt.Errorf("coordinator broker %s for group %s not found in metadata",
			partition.Leader, groupID)
	}
	return broker.ID, broker.Addr, nil
}

// isCoordinatorFor reports whether this broker is the coordinator for the
// given consumer group.
func (b *Broker) isCoordinatorFor(groupID string) bool {
	id, _, err := b.FindCoordinator(groupID)
	return err == nil && id == b.nodeID
}

// coordinatorRoute decides how a group-scoped request should be handled:
//
//   - proxy == false: handle locally (either we are the coordinator, or the
//     offsets topic does not exist and routing is disabled).
//   - proxy == true:  forward to grpcAddr, the coordinator's gRPC address.
//
// An error means the offsets topic exists but the coordinator cannot be
// resolved right now (e.g. leadership in flux).
func (b *Broker) coordinatorRoute(groupID string) (proxy bool, grpcAddr string, err error) {
	if _, ok := b.metadataStore.GetTopic(metadata.OffsetsTopicName); !ok {
		return false, "", nil
	}
	id, addr, err := b.FindCoordinator(groupID)
	if err != nil {
		return false, "", err
	}
	if id == b.nodeID {
		return false, "", nil
	}
	grpcAddr = grpcAddrForBroker(addr)
	if grpcAddr == "" {
		return false, "", fmt.Errorf("cannot derive gRPC address for coordinator %s (%s)", id, addr)
	}
	return true, grpcAddr, nil
}

// offsetRecordKey builds the stable composite key under which a group's
// committed offset for one topic-partition is stored in the offsets topic:
// groupID \x00 topic \x00 partition. The key drives log compaction (later
// commits for the same group/topic/partition replace earlier ones).
func offsetRecordKey(groupID, topic string, partition int32) []byte {
	return []byte(groupID + "\x00" + topic + "\x00" + strconv.FormatInt(int64(partition), 10))
}

// parseOffsetRecordKey is the inverse of offsetRecordKey.
func parseOffsetRecordKey(key []byte) (groupID, topic string, partition int32, ok bool) {
	parts := strings.SplitN(string(key), "\x00", 3)
	if len(parts) != 3 {
		return "", "", 0, false
	}
	p, err := strconv.ParseInt(parts[2], 10, 32)
	if err != nil {
		return "", "", 0, false
	}
	return parts[0], parts[1], int32(p), true
}

// proxiedGroupResult adapts a coordinator's gRPC JoinGroup/SyncGroup response
// to protocol.ConsumerGroupInterface (and, structurally, to
// network.ConsumerGroupResult) for the broker that proxied the request. It
// carries only what the network layer needs to answer the calling member:
// group ID, generation, leader ID, and the calling member's own partitions.
type proxiedGroupResult struct {
	groupID    string
	generation int32
	leaderID   string
	memberID   string
	partitions []int32
}

func (r *proxiedGroupResult) GetGroupID() string    { return r.groupID }
func (r *proxiedGroupResult) GetGeneration() int32  { return r.generation }
func (r *proxiedGroupResult) GetLeaderID() string   { return r.leaderID }
func (r *proxiedGroupResult) GetMembers() map[string]protocol.ConsumerMemberInterface {
	// Full membership lives only on the coordinator; proxied responses do not
	// need it (the network handlers only use the calling member's view).
	return map[string]protocol.ConsumerMemberInterface{}
}
func (r *proxiedGroupResult) GetAssignments() map[string][]int32 {
	if r.partitions == nil {
		return map[string][]int32{}
	}
	return map[string][]int32{r.memberID: append([]int32(nil), r.partitions...)}
}
