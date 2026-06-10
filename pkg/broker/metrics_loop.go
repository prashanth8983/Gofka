package broker

import (
	"strconv"
	"syscall"
	"time"

	"github.com/prashanth8983/gofka/pkg/metrics"
)

// diskUsage returns used and total bytes for the filesystem containing path.
func diskUsage(path string) (used, total uint64) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, 0
	}
	total = uint64(stat.Blocks) * uint64(stat.Bsize)
	free := uint64(stat.Bavail) * uint64(stat.Bsize)
	if total >= free {
		used = total - free
	}
	return used, total
}

// startMetricsLoop periodically publishes gauges that need polling: Raft
// state, consumer lag, partition high-watermarks, and log sizes.
func (b *Broker) startMetricsLoop() {
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-b.ctx.Done():
				return
			case <-ticker.C:
				b.publishMetrics()
			}
		}
	}()
}

func (b *Broker) publishMetrics() {
	// Raft consensus metrics.
	if b.consensus != nil {
		state := 0
		switch b.consensus.State() {
		case "Candidate":
			state = 1
		case "Leader":
			state = 2
		}
		metrics.UpdateRaftMetrics(b.nodeID, state, b.consensus.Term(),
			b.consensus.CommitIndex(), b.consensus.AppliedIndex(), b.consensus.PeerCount())
	}

	// Topic / partition counts.
	topics := b.metadataStore.GetTopics()
	metrics.TopicsCount.Set(float64(len(topics)))
	for _, t := range topics {
		metrics.PartitionsCount.WithLabelValues(t.Name).Set(float64(t.NumPartitions))
	}

	// Log sizes and high-watermarks for locally hosted partitions.
	b.mu.RLock()
	logs := make(map[string]*logRef, len(b.logs))
	for key, l := range b.logs {
		if l != nil {
			logs[key] = &logRef{log: l}
		}
	}
	b.mu.RUnlock()

	for _, t := range topics {
		for p := int32(0); p < t.NumPartitions; p++ {
			ref, ok := logs[logKey(t.Name, p)]
			if !ok {
				continue
			}
			pl := strconv.Itoa(int(p))
			metrics.LogSizeBytes.WithLabelValues(t.Name, pl).Set(float64(ref.log.Size()))
			metrics.HighWatermark.WithLabelValues(t.Name, pl).Set(float64(b.replicationManager.GetHighWatermark(t.Name, p)))
		}
	}

	// Consumer lag: committed offset vs high-watermark.
	for groupID, topicOffsets := range b.offsetManager.OffsetSnapshot() {
		for topic, partitionOffsets := range topicOffsets {
			for partition, committed := range partitionOffsets {
				hw := b.replicationManager.GetHighWatermark(topic, partition)
				lag := hw - committed
				if lag < 0 {
					lag = 0
				}
				metrics.ConsumerLag.WithLabelValues(groupID, topic, strconv.Itoa(int(partition))).Set(float64(lag))
			}
		}
	}
}

type logRef struct{ log interface{ Size() int64 } }
