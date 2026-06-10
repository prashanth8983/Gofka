package broker

import (
	"context"
	"fmt"

	gofkav1 "github.com/prashanth8983/gofka/api/v1"
)

// OffsetForLeaderEpoch serves a follower's leader-epoch query (KIP-101): for
// the largest leader epoch <= the requested one, it returns that epoch and
// the offset where it ends (the start offset of the next epoch, or the LEO
// for the current epoch). Followers use the answer to truncate divergent
// records precisely after a leadership change.
func (w *grpcBrokerWrapper) OffsetForLeaderEpoch(ctx context.Context, req *gofkav1.OffsetForLeaderEpochRequest) (*gofkav1.OffsetForLeaderEpochResponse, error) {
	return w.broker.replicationManager.HandleOffsetForLeaderEpoch(req), nil
}

// HandleOffsetForLeaderEpoch answers an OffsetForLeaderEpoch request against
// the local leader-epoch checkpoint. Only the partition leader may answer;
// followers reject so the requester retries after a metadata refresh.
func (rm *ReplicaManager) HandleOffsetForLeaderEpoch(req *gofkav1.OffsetForLeaderEpochRequest) *gofkav1.OffsetForLeaderEpochResponse {
	resp := &gofkav1.OffsetForLeaderEpochResponse{}

	if !rm.IsLeader(req.Topic, req.Partition) {
		resp.Error = fmt.Sprintf("not leader for %s-%d", req.Topic, req.Partition)
		return resp
	}

	log := rm.broker.getLog(req.Topic, req.Partition)
	if log == nil {
		resp.Error = fmt.Sprintf("log not found for %s-%d", req.Topic, req.Partition)
		return resp
	}

	foundEpoch, endOffset, ok := log.EndOffsetForEpoch(req.LeaderEpoch)
	if !ok {
		// No usable epoch history (none recorded, or everything recorded is
		// newer than the requested epoch): answer -1 + LEO so the follower
		// falls back to coarse LEO-comparison truncation.
		resp.LeaderEpoch = -1
		resp.EndOffset = log.GetLogEndOffset()
		return resp
	}

	resp.LeaderEpoch = foundEpoch
	resp.EndOffset = endOffset
	return resp
}
