package broker

import (
	"context"
	"fmt"

	"github.com/hashicorp/raft"
	"go.uber.org/zap"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
	"github.com/prashanth8983/gofka/pkg/logger"
	"github.com/prashanth8983/gofka/pkg/metadata"
)

// grpcBrokerWrapper wraps the broker to implement gRPC service interface
type grpcBrokerWrapper struct {
	gofkav1.UnimplementedGofkaServiceServer
	broker *Broker
}

// ReplicaFetch handles replica fetch requests from followers. All the
// correctness logic (epoch fencing, progress tracking, HW advancement) lives
// in the ReplicaManager.
func (w *grpcBrokerWrapper) ReplicaFetch(ctx context.Context, req *gofkav1.ReplicaFetchRequest) (*gofkav1.ReplicaFetchResponse, error) {
	return w.broker.replicationManager.HandleReplicaFetch(req), nil
}

// ReplicaHeartbeat reports the partition's true high-watermark. Replication
// progress is tracked through ReplicaFetch; this exists for liveness checks.
func (w *grpcBrokerWrapper) ReplicaHeartbeat(ctx context.Context, req *gofkav1.ReplicaHeartbeatRequest) (*gofkav1.ReplicaHeartbeatResponse, error) {
	if !w.broker.replicationManager.IsLeader(req.Topic, req.Partition) {
		return &gofkav1.ReplicaHeartbeatResponse{
			Success: false,
			Error:   fmt.Sprintf("not leader for %s-%d", req.Topic, req.Partition),
		}, nil
	}
	return &gofkav1.ReplicaHeartbeatResponse{
		Success:       true,
		HighWatermark: w.broker.replicationManager.GetHighWatermark(req.Topic, req.Partition),
		LeaderId:      w.broker.nodeID,
	}, nil
}

// BrokerHeartbeat handles broker liveness/ISR reports. Only the controller
// (Raft leader) accepts them; other brokers redirect.
func (w *grpcBrokerWrapper) BrokerHeartbeat(ctx context.Context, req *gofkav1.BrokerHeartbeatRequest) (*gofkav1.BrokerHeartbeatResponse, error) {
	if w.broker.consensus == nil || !w.broker.consensus.IsLeader() {
		leaderAddr := ""
		if w.broker.consensus != nil {
			leaderAddr = string(w.broker.consensus.GetLeader())
		}
		return &gofkav1.BrokerHeartbeatResponse{
			Success:       false,
			Error:         "not the controller",
			IsLeader:      false,
			LeaderAddress: leaderAddr,
		}, nil
	}

	w.broker.handleBrokerHeartbeat(req)
	return &gofkav1.BrokerHeartbeatResponse{Success: true, IsLeader: true}, nil
}

// JoinCluster handles cluster join requests from new nodes
func (w *grpcBrokerWrapper) JoinCluster(ctx context.Context, req *gofkav1.JoinClusterRequest) (*gofkav1.JoinClusterResponse, error) {
	logger.Info("Received join cluster request",
		zap.String("node_id", req.NodeId),
		zap.String("raft_addr", req.RaftAddress),
		zap.String("broker_addr", req.BrokerAddress))

	// Check if we're the leader
	isLeader := w.broker.consensus.IsLeader()
	leaderAddr := string(w.broker.consensus.GetLeader())

	if !isLeader {
		// We're not the leader, return the leader address
		return &gofkav1.JoinClusterResponse{
			Success:       false,
			Error:         "not the leader",
			LeaderAddress: leaderAddr,
			IsLeader:      false,
		}, nil
	}

	// We're the leader, add the new node to the cluster
	err := w.broker.consensus.AddVoter(
		raft.ServerID(req.NodeId),
		raft.ServerAddress(req.RaftAddress),
	)

	if err != nil {
		return &gofkav1.JoinClusterResponse{
			Success:       false,
			Error:         fmt.Sprintf("failed to add voter: %v", err),
			LeaderAddress: leaderAddr,
			IsLeader:      true,
		}, nil
	}

	logger.Info("Successfully added node to cluster", zap.String("node_id", req.NodeId))

	return &gofkav1.JoinClusterResponse{
		Success:       true,
		LeaderAddress: leaderAddr,
		IsLeader:      true,
	}, nil
}

// Produce implements the gRPC Produce method
func (w *grpcBrokerWrapper) Produce(ctx context.Context, req *gofkav1.ProduceRequest) (*gofkav1.ProduceResponse, error) {
	// Not implemented via gRPC - use binary protocol
	return &gofkav1.ProduceResponse{}, fmt.Errorf("use binary protocol for produce requests")
}

// Consume implements the gRPC Consume method
func (w *grpcBrokerWrapper) Consume(ctx context.Context, req *gofkav1.ConsumeRequest) (*gofkav1.ConsumeResponse, error) {
	// Not implemented via gRPC - use binary protocol
	return &gofkav1.ConsumeResponse{}, fmt.Errorf("use binary protocol for consume requests")
}

// GetMetadata implements the gRPC GetMetadata method
func (w *grpcBrokerWrapper) GetMetadata(ctx context.Context, req *gofkav1.MetadataRequest) (*gofkav1.MetadataResponse, error) {
	// Not implemented via gRPC - use binary protocol
	return &gofkav1.MetadataResponse{}, fmt.Errorf("use binary protocol for metadata requests")
}

// CreateTopic implements the gRPC CreateTopic method (renamed from CreateTopicGRPC)
func (w *grpcBrokerWrapper) CreateTopic(ctx context.Context, req *gofkav1.CreateTopicRequest) (*gofkav1.CreateTopicResponse, error) {
	err := w.broker.CreateTopicWithReplication(req.TopicName, req.NumPartitions, req.ReplicationFactor)
	if err != nil {
		return &gofkav1.CreateTopicResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}
	return &gofkav1.CreateTopicResponse{
		Success: true,
		Message: "Topic created successfully",
	}, nil
}

// notController reports whether this broker must refuse a forwarded admin
// request: it is not the Raft leader while a leader exists elsewhere. The
// gRPC handlers are the receiving end of admin forwarding, so they must
// never re-forward — returning an error here breaks any potential loop.
func (w *grpcBrokerWrapper) notController() bool {
	return w.broker.consensus != nil &&
		!w.broker.consensus.IsLeader() &&
		string(w.broker.consensus.GetLeader()) != ""
}

// DeleteTopic handles a (possibly forwarded) topic deletion on the
// controller. After the Raft apply, local logs for the topic are swept.
func (w *grpcBrokerWrapper) DeleteTopic(ctx context.Context, req *gofkav1.DeleteTopicRequest) (*gofkav1.DeleteTopicResponse, error) {
	if w.notController() {
		return &gofkav1.DeleteTopicResponse{Success: false, Error: "not the controller"}, nil
	}
	if err := w.broker.DeleteTopic(req.TopicName); err != nil {
		return &gofkav1.DeleteTopicResponse{Success: false, Error: err.Error()}, nil
	}
	w.broker.cleanupDeletedTopics()
	return &gofkav1.DeleteTopicResponse{Success: true}, nil
}

// ReassignPartition handles a (possibly forwarded) partition reassignment on
// the controller.
func (w *grpcBrokerWrapper) ReassignPartition(ctx context.Context, req *gofkav1.ReassignPartitionRequest) (*gofkav1.ReassignPartitionResponse, error) {
	if w.notController() {
		return &gofkav1.ReassignPartitionResponse{Success: false, Error: "not the controller"}, nil
	}
	if err := w.broker.ReassignPartition(req.Topic, req.Partition, req.Replicas); err != nil {
		return &gofkav1.ReassignPartitionResponse{Success: false, Error: err.Error()}, nil
	}
	return &gofkav1.ReassignPartitionResponse{Success: true}, nil
}

// requireCoordinator checks that this broker may serve a group-scoped request
// locally. These gRPC handlers are the receiving end of coordinator proxying,
// so they must NEVER re-proxy: if this broker is not the coordinator either
// (e.g. leadership moved while the request was in flight), a clear error is
// returned and the original broker retries against fresh metadata.
func (w *grpcBrokerWrapper) requireCoordinator(groupID string) error {
	if _, ok := w.broker.metadataStore.GetTopic(metadata.OffsetsTopicName); !ok {
		return nil // routing disabled — legacy/standalone mode
	}
	if w.broker.isCoordinatorFor(groupID) {
		return nil
	}
	id, _, err := w.broker.FindCoordinator(groupID)
	if err != nil {
		return fmt.Errorf("not coordinator for group %s: %v", groupID, err)
	}
	return fmt.Errorf("not coordinator for group %s (coordinator is %s)", groupID, id)
}

// requireTxnCoordinator checks that this broker may serve a transactional-id
// scoped request locally. Like requireCoordinator, these handlers are the
// receiving end of coordinator proxying and must NEVER re-proxy: if this
// broker is not the coordinator (e.g. leadership moved mid-flight), a clear
// error is returned and the sender retries against fresh metadata.
func (w *grpcBrokerWrapper) requireTxnCoordinator(txnID string) error {
	if _, ok := w.broker.metadataStore.GetTopic(metadata.TxnTopicName); !ok {
		return nil // txn topic not provisioned — standalone mode
	}
	if w.broker.isTxnCoordinatorFor(txnID) {
		return nil
	}
	id, _, err := w.broker.FindTxnCoordinator(txnID)
	if err != nil {
		return fmt.Errorf("not txn coordinator for %s: %v", txnID, err)
	}
	return fmt.Errorf("not txn coordinator for %s (coordinator is %s)", txnID, id)
}

// InitProducerId handles a (possibly proxied) producer session init on the
// transactional id's coordinator.
func (w *grpcBrokerWrapper) InitProducerId(ctx context.Context, req *gofkav1.InitProducerIdRequest) (*gofkav1.InitProducerIdResponse, error) {
	if req.TransactionalId == "" {
		// Idempotence-only session: any broker can mint a synthetic pid.
		pid, epoch, err := w.broker.InitProducerID("", req.TransactionTimeoutMs)
		if err != nil {
			return &gofkav1.InitProducerIdResponse{Error: err.Error()}, nil
		}
		return &gofkav1.InitProducerIdResponse{ProducerId: pid, ProducerEpoch: epoch}, nil
	}
	if err := w.requireTxnCoordinator(req.TransactionalId); err != nil {
		return &gofkav1.InitProducerIdResponse{Error: err.Error()}, nil
	}
	pid, epoch, err := w.broker.txnCoordinator.initProducerIDLocal(req.TransactionalId, req.TransactionTimeoutMs)
	if err != nil {
		return &gofkav1.InitProducerIdResponse{Error: err.Error()}, nil
	}
	return &gofkav1.InitProducerIdResponse{ProducerId: pid, ProducerEpoch: epoch}, nil
}

// AddPartitionsToTxn handles partition registration on the coordinator.
func (w *grpcBrokerWrapper) AddPartitionsToTxn(ctx context.Context, req *gofkav1.AddPartitionsToTxnRequest) (*gofkav1.AddPartitionsToTxnResponse, error) {
	if err := w.requireTxnCoordinator(req.TransactionalId); err != nil {
		return &gofkav1.AddPartitionsToTxnResponse{Success: false, Error: err.Error()}, nil
	}
	if err := w.broker.txnCoordinator.addPartitionsLocal(req.TransactionalId, req.ProducerId, req.ProducerEpoch, req.Topic, req.Partitions); err != nil {
		return &gofkav1.AddPartitionsToTxnResponse{Success: false, Error: err.Error()}, nil
	}
	return &gofkav1.AddPartitionsToTxnResponse{Success: true}, nil
}

// TxnOffsetCommit handles a staged offset commit on the coordinator.
func (w *grpcBrokerWrapper) TxnOffsetCommit(ctx context.Context, req *gofkav1.TxnOffsetCommitRequest) (*gofkav1.TxnOffsetCommitResponse, error) {
	if err := w.requireTxnCoordinator(req.TransactionalId); err != nil {
		return &gofkav1.TxnOffsetCommitResponse{Success: false, Error: err.Error()}, nil
	}
	if err := w.broker.txnCoordinator.txnOffsetCommitLocal(req.TransactionalId, req.ProducerId, req.ProducerEpoch, req.GroupId, req.Topic, req.Partition, req.Offset); err != nil {
		return &gofkav1.TxnOffsetCommitResponse{Success: false, Error: err.Error()}, nil
	}
	return &gofkav1.TxnOffsetCommitResponse{Success: true}, nil
}

// EndTxn handles transaction commit/abort on the coordinator.
func (w *grpcBrokerWrapper) EndTxn(ctx context.Context, req *gofkav1.EndTxnRequest) (*gofkav1.EndTxnResponse, error) {
	if err := w.requireTxnCoordinator(req.TransactionalId); err != nil {
		return &gofkav1.EndTxnResponse{Success: false, Error: err.Error()}, nil
	}
	if err := w.broker.txnCoordinator.endTxnLocal(req.TransactionalId, req.ProducerId, req.ProducerEpoch, req.Committed); err != nil {
		return &gofkav1.EndTxnResponse{Success: false, Error: err.Error()}, nil
	}
	return &gofkav1.EndTxnResponse{Success: true}, nil
}

// WriteTxnMarker appends a commit/abort control record on a partition this
// broker leads. Sent by transaction coordinators during EndTxn; never
// re-forwarded (the coordinator retries against fresh metadata on error).
func (w *grpcBrokerWrapper) WriteTxnMarker(ctx context.Context, req *gofkav1.WriteTxnMarkerRequest) (*gofkav1.WriteTxnMarkerResponse, error) {
	if err := w.broker.writeTxnMarkerLocal(req.Topic, req.Partition, req.ProducerId, req.ProducerEpoch, req.Committed); err != nil {
		return &gofkav1.WriteTxnMarkerResponse{Success: false, Error: err.Error()}, nil
	}
	return &gofkav1.WriteTxnMarkerResponse{Success: true}, nil
}

// OffsetCommit handles a proxied offset commit on the group's coordinator.
func (w *grpcBrokerWrapper) OffsetCommit(ctx context.Context, req *gofkav1.OffsetCommitRequest) (*gofkav1.OffsetCommitResponse, error) {
	if err := w.requireCoordinator(req.GroupId); err != nil {
		return &gofkav1.OffsetCommitResponse{Success: false, Error: err.Error()}, nil
	}
	if err := w.broker.offsetManager.commitOffsetLocal(req.GroupId, req.Topic, req.Partition, req.Offset, req.Metadata); err != nil {
		return &gofkav1.OffsetCommitResponse{Success: false, Error: err.Error()}, nil
	}
	return &gofkav1.OffsetCommitResponse{Success: true}, nil
}

// OffsetFetch handles a proxied offset fetch on the group's coordinator.
func (w *grpcBrokerWrapper) OffsetFetch(ctx context.Context, req *gofkav1.OffsetFetchRequest) (*gofkav1.OffsetFetchResponse, error) {
	if err := w.requireCoordinator(req.GroupId); err != nil {
		return &gofkav1.OffsetFetchResponse{Offset: -1, Error: err.Error()}, nil
	}
	offset, err := w.broker.offsetManager.fetchOffsetLocal(req.GroupId, req.Topic, req.Partition)
	if err != nil {
		return &gofkav1.OffsetFetchResponse{Offset: -1, Error: err.Error()}, nil
	}
	return &gofkav1.OffsetFetchResponse{Offset: offset}, nil
}

// JoinGroup handles a proxied group join on the group's coordinator.
func (w *grpcBrokerWrapper) JoinGroup(ctx context.Context, req *gofkav1.JoinGroupRequest) (*gofkav1.JoinGroupResponse, error) {
	if err := w.requireCoordinator(req.GroupId); err != nil {
		return &gofkav1.JoinGroupResponse{Error: err.Error()}, nil
	}
	group, err := w.broker.consumerGroupCoordinator.joinGroupInternal(
		req.GroupId, req.MemberId, req.ClientId, req.ClientHost, "", req.SessionTimeout, req.Subscriptions)
	if err != nil {
		return &gofkav1.JoinGroupResponse{Error: err.Error()}, nil
	}
	return &gofkav1.JoinGroupResponse{
		GroupId:    group.GetGroupID(),
		Generation: group.GetGeneration(),
		MemberId:   req.MemberId,
		LeaderId:   group.GetLeaderID(),
	}, nil
}

// Heartbeat handles a proxied consumer heartbeat on the group's coordinator.
func (w *grpcBrokerWrapper) Heartbeat(ctx context.Context, req *gofkav1.HeartbeatRequest) (*gofkav1.HeartbeatResponse, error) {
	if err := w.requireCoordinator(req.GroupId); err != nil {
		return &gofkav1.HeartbeatResponse{Success: false, Error: err.Error()}, nil
	}
	if err := w.broker.consumerGroupCoordinator.heartbeatLocal(req.GroupId, req.MemberId, req.Generation); err != nil {
		return &gofkav1.HeartbeatResponse{Success: false, Error: err.Error()}, nil
	}
	return &gofkav1.HeartbeatResponse{Success: true}, nil
}

// SyncGroup handles a proxied group sync on the group's coordinator.
func (w *grpcBrokerWrapper) SyncGroup(ctx context.Context, req *gofkav1.SyncGroupRequest) (*gofkav1.SyncGroupResponse, error) {
	if err := w.requireCoordinator(req.GroupId); err != nil {
		return &gofkav1.SyncGroupResponse{Error: err.Error()}, nil
	}
	group, err := w.broker.consumerGroupCoordinator.syncGroupLocal(req.GroupId, req.MemberId, req.Generation)
	if err != nil {
		return &gofkav1.SyncGroupResponse{Error: err.Error()}, nil
	}
	return &gofkav1.SyncGroupResponse{
		AssignedPartitions: group.GetAssignments()[req.MemberId],
		Generation:         group.GetGeneration(),
	}, nil
}

// LeaveGroup handles a proxied group leave on the group's coordinator.
func (w *grpcBrokerWrapper) LeaveGroup(ctx context.Context, req *gofkav1.LeaveGroupRequest) (*gofkav1.LeaveGroupResponse, error) {
	if err := w.requireCoordinator(req.GroupId); err != nil {
		return &gofkav1.LeaveGroupResponse{Success: false, Error: err.Error()}, nil
	}
	if err := w.broker.consumerGroupCoordinator.leaveGroupLocal(req.GroupId, req.MemberId); err != nil {
		return &gofkav1.LeaveGroupResponse{Success: false, Error: err.Error()}, nil
	}
	return &gofkav1.LeaveGroupResponse{Success: true}, nil
}
