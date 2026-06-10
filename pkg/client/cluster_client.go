package client

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/prashanth8983/gofka/api/v1"
	"google.golang.org/protobuf/proto"
)

// ClusterClient is a client for interacting with the Gofka cluster to fetch metadata.
type ClusterClient struct {
	mu     sync.RWMutex
	conn   net.Conn
	addr   string
	ctx    context.Context
	cancel context.CancelFunc

	// Configuration
	timeout time.Duration
	sec     *SecurityConfig
}

// NewClusterClient creates a new ClusterClient instance using plain TCP and
// no authentication.
func NewClusterClient(addr string, timeout time.Duration) *ClusterClient {
	return NewClusterClientWithSecurity(addr, timeout, nil)
}

// NewClusterClientWithSecurity creates a ClusterClient whose connections are
// secured per sec (TLS and/or SASL). A nil sec behaves exactly like
// NewClusterClient.
func NewClusterClientWithSecurity(addr string, timeout time.Duration, sec *SecurityConfig) *ClusterClient {
	ctx, cancel := context.WithCancel(context.Background())
	return &ClusterClient{
		addr:    addr,
		ctx:     ctx,
		cancel:  cancel,
		timeout: timeout,
		sec:     sec,
	}
}

// Security returns the connection security configuration this client was
// created with (nil for plaintext/unauthenticated). Producers and consumers
// inherit it for their direct partition-leader connections unless overridden.
func (c *ClusterClient) Security() *SecurityConfig {
	return c.sec
}

// Connect establishes a connection to a broker, performing the TLS and SASL
// handshakes when configured. Because every reconnect goes through Connect,
// a connection dropped by roundTrip is automatically re-authenticated on the
// next call.
func (c *ClusterClient) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		return nil
	}

	conn, err := dialBroker(c.addr, c.timeout, c.sec)
	if err != nil {
		return fmt.Errorf("failed to connect to broker: %w", err)
	}

	c.conn = conn
	return nil
}

// Close closes the client connection.
func (c *ClusterClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		c.cancel()
		return c.conn.Close()
	}
	return nil
}

// roundTrip sends a request and reads the matching response. The connection
// is used serially under the lock; on any I/O error the connection is dropped
// so the next call reconnects.
func (c *ClusterClient) roundTrip(req *gofkav1.Request) (*gofkav1.Response, error) {
	if err := c.Connect(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	conn := c.conn
	if conn == nil {
		return nil, fmt.Errorf("not connected")
	}

	reqBuf, err := proto.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	fail := func(stage string, err error) (*gofkav1.Response, error) {
		conn.Close()
		c.conn = nil
		return nil, fmt.Errorf("%s: %w", stage, err)
	}

	conn.SetWriteDeadline(time.Now().Add(c.timeout))
	if err := binary.Write(conn, binary.BigEndian, uint32(len(reqBuf))); err != nil {
		return fail("failed to write request length", err)
	}
	if _, err := conn.Write(reqBuf); err != nil {
		return fail("failed to write request", err)
	}

	conn.SetReadDeadline(time.Now().Add(c.timeout))
	lenBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, lenBuf); err != nil {
		return fail("failed to read response length", err)
	}
	msgLen := binary.BigEndian.Uint32(lenBuf)

	respBuf := make([]byte, msgLen)
	if _, err := io.ReadFull(conn, respBuf); err != nil {
		return fail("failed to read response", err)
	}

	resp := &gofkav1.Response{}
	if err := proto.Unmarshal(respBuf, resp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	return resp, nil
}

// GetMetadata fetches cluster metadata.
func (c *ClusterClient) GetMetadata(topics []string) (*gofkav1.MetadataResponse, error) {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_MetadataRequest{
			MetadataRequest: &gofkav1.MetadataRequest{Topics: topics},
		},
	})
	if err != nil {
		return nil, err
	}

	metadataResp, ok := resp.Value.(*gofkav1.Response_MetadataResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	return metadataResp.MetadataResponse, nil
}

// CreateTopic sends a CreateTopicRequest to the broker.
func (c *ClusterClient) CreateTopic(topicName string, numPartitions, replicationFactor int32) (*gofkav1.CreateTopicResponse, error) {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_CreateTopicRequest{
			CreateTopicRequest: &gofkav1.CreateTopicRequest{
				TopicName:         topicName,
				NumPartitions:     numPartitions,
				ReplicationFactor: replicationFactor,
			},
		},
	})
	if err != nil {
		return nil, err
	}

	createTopicResp, ok := resp.Value.(*gofkav1.Response_CreateTopicResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	return createTopicResp.CreateTopicResponse, nil
}

// CreateTopicWithConfig is CreateTopic with per-topic config overrides
// (e.g. {"cleanup.policy": "compact", "max.message.bytes": "1048576"}).
// The broker validates the config and rejects unknown keys or bad values.
func (c *ClusterClient) CreateTopicWithConfig(topicName string, partitions, rf int32, config map[string]string) (*gofkav1.CreateTopicResponse, error) {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_CreateTopicRequest{
			CreateTopicRequest: &gofkav1.CreateTopicRequest{
				TopicName:         topicName,
				NumPartitions:     partitions,
				ReplicationFactor: rf,
				Config:            config,
			},
		},
	})
	if err != nil {
		return nil, err
	}

	createTopicResp, ok := resp.Value.(*gofkav1.Response_CreateTopicResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	return createTopicResp.CreateTopicResponse, nil
}

// InitProducerID starts (or resumes) a producer session on the broker. A
// non-empty transactionalID returns a stable producer id whose new epoch
// fences every earlier session with the same id.
func (c *ClusterClient) InitProducerID(transactionalID string, timeoutMs int32) (producerID string, producerEpoch int32, err error) {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_InitProducerIdRequest{
			InitProducerIdRequest: &gofkav1.InitProducerIdRequest{
				TransactionalId:      transactionalID,
				TransactionTimeoutMs: timeoutMs,
			},
		},
	})
	if err != nil {
		return "", 0, err
	}

	initResp, ok := resp.Value.(*gofkav1.Response_InitProducerIdResponse)
	if !ok {
		return "", 0, fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if initResp.InitProducerIdResponse.Error != "" {
		return "", 0, fmt.Errorf("init producer id failed: %s", initResp.InitProducerIdResponse.Error)
	}
	return initResp.InitProducerIdResponse.ProducerId, initResp.InitProducerIdResponse.ProducerEpoch, nil
}

// AddPartitionsToTxn registers partitions touched by the current transaction
// with its coordinator. Must be called before producing to those partitions.
func (c *ClusterClient) AddPartitionsToTxn(transactionalID, producerID string, producerEpoch int32, topic string, partitions []int32) error {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_AddPartitionsToTxnRequest{
			AddPartitionsToTxnRequest: &gofkav1.AddPartitionsToTxnRequest{
				TransactionalId: transactionalID,
				ProducerId:      producerID,
				ProducerEpoch:   producerEpoch,
				Topic:           topic,
				Partitions:      partitions,
			},
		},
	})
	if err != nil {
		return err
	}

	addResp, ok := resp.Value.(*gofkav1.Response_AddPartitionsToTxnResponse)
	if !ok {
		return fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if !addResp.AddPartitionsToTxnResponse.Success {
		return fmt.Errorf("add partitions to txn failed: %s", addResp.AddPartitionsToTxnResponse.Error)
	}
	return nil
}

// TxnOffsetCommit stages a consumer-offset commit inside a transaction; it is
// applied only if the transaction commits.
func (c *ClusterClient) TxnOffsetCommit(transactionalID, producerID string, producerEpoch int32, groupID, topic string, partition int32, offset int64) error {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_TxnOffsetCommitRequest{
			TxnOffsetCommitRequest: &gofkav1.TxnOffsetCommitRequest{
				TransactionalId: transactionalID,
				ProducerId:      producerID,
				ProducerEpoch:   producerEpoch,
				GroupId:         groupID,
				Topic:           topic,
				Partition:       partition,
				Offset:          offset,
			},
		},
	})
	if err != nil {
		return err
	}

	tocResp, ok := resp.Value.(*gofkav1.Response_TxnOffsetCommitResponse)
	if !ok {
		return fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if !tocResp.TxnOffsetCommitResponse.Success {
		return fmt.Errorf("txn offset commit failed: %s", tocResp.TxnOffsetCommitResponse.Error)
	}
	return nil
}

// EndTxn commits (committed=true) or aborts (committed=false) the open
// transaction for the given transactional id.
func (c *ClusterClient) EndTxn(transactionalID, producerID string, producerEpoch int32, committed bool) error {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_EndTxnRequest{
			EndTxnRequest: &gofkav1.EndTxnRequest{
				TransactionalId: transactionalID,
				ProducerId:      producerID,
				ProducerEpoch:   producerEpoch,
				Committed:       committed,
			},
		},
	})
	if err != nil {
		return err
	}

	endResp, ok := resp.Value.(*gofkav1.Response_EndTxnResponse)
	if !ok {
		return fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if !endResp.EndTxnResponse.Success {
		return fmt.Errorf("end txn failed: %s", endResp.EndTxnResponse.Error)
	}
	return nil
}

// DeleteTopic sends a DeleteTopicRequest to the broker. Deleting a topic
// that does not exist is a no-op on the broker side.
func (c *ClusterClient) DeleteTopic(topicName string) error {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_DeleteTopicRequest{
			DeleteTopicRequest: &gofkav1.DeleteTopicRequest{
				TopicName: topicName,
			},
		},
	})
	if err != nil {
		return err
	}

	deleteResp, ok := resp.Value.(*gofkav1.Response_DeleteTopicResponse)
	if !ok {
		return fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if !deleteResp.DeleteTopicResponse.Success {
		return fmt.Errorf("delete topic failed: %s", deleteResp.DeleteTopicResponse.Error)
	}
	return nil
}

// JoinGroup joins a consumer group and returns the coordinator's response
// (member ID and generation).
func (c *ClusterClient) JoinGroup(groupID, memberID, clientID, clientHost string, sessionTimeout int32, subscriptions []string) (*gofkav1.JoinGroupResponse, error) {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_JoinGroupRequest{
			JoinGroupRequest: &gofkav1.JoinGroupRequest{
				GroupId:        groupID,
				MemberId:       memberID,
				ClientId:       clientID,
				ClientHost:     clientHost,
				SessionTimeout: sessionTimeout,
				Subscriptions:  subscriptions,
			},
		},
	})
	if err != nil {
		return nil, err
	}

	joinResp, ok := resp.Value.(*gofkav1.Response_JoinGroupResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if joinResp.JoinGroupResponse.Error != "" {
		return nil, fmt.Errorf("join group failed: %s", joinResp.JoinGroupResponse.Error)
	}
	return joinResp.JoinGroupResponse, nil
}

// SyncGroup completes the rebalance handshake and returns the partitions
// assigned to this member.
func (c *ClusterClient) SyncGroup(groupID, memberID string, generation int32) (*gofkav1.SyncGroupResponse, error) {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_SyncGroupRequest{
			SyncGroupRequest: &gofkav1.SyncGroupRequest{
				GroupId:    groupID,
				MemberId:   memberID,
				Generation: generation,
			},
		},
	})
	if err != nil {
		return nil, err
	}

	syncResp, ok := resp.Value.(*gofkav1.Response_SyncGroupResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if syncResp.SyncGroupResponse.Error != "" {
		return nil, fmt.Errorf("sync group failed: %s", syncResp.SyncGroupResponse.Error)
	}
	return syncResp.SyncGroupResponse, nil
}

// Heartbeat notifies the coordinator that this member is alive.
func (c *ClusterClient) Heartbeat(groupID, memberID string, generation int32) error {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_HeartbeatRequest{
			HeartbeatRequest: &gofkav1.HeartbeatRequest{
				GroupId:    groupID,
				MemberId:   memberID,
				Generation: generation,
			},
		},
	})
	if err != nil {
		return err
	}

	hbResp, ok := resp.Value.(*gofkav1.Response_HeartbeatResponse)
	if !ok {
		return fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if !hbResp.HeartbeatResponse.Success {
		return fmt.Errorf("heartbeat failed: %s", hbResp.HeartbeatResponse.Error)
	}
	return nil
}

// LeaveGroup removes this member from the consumer group, triggering a
// rebalance of its partitions.
func (c *ClusterClient) LeaveGroup(groupID, memberID string) error {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_LeaveGroupRequest{
			LeaveGroupRequest: &gofkav1.LeaveGroupRequest{
				GroupId:  groupID,
				MemberId: memberID,
			},
		},
	})
	if err != nil {
		return err
	}

	leaveResp, ok := resp.Value.(*gofkav1.Response_LeaveGroupResponse)
	if !ok {
		return fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if !leaveResp.LeaveGroupResponse.Success {
		return fmt.Errorf("leave group failed: %s", leaveResp.LeaveGroupResponse.Error)
	}
	return nil
}

// CommitOffset commits a consumed offset for a group/topic/partition.
func (c *ClusterClient) CommitOffset(groupID, topic string, partition int32, offset int64, metadata string) error {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_OffsetCommitRequest{
			OffsetCommitRequest: &gofkav1.OffsetCommitRequest{
				GroupId:   groupID,
				Topic:     topic,
				Partition: partition,
				Offset:    offset,
				Metadata:  metadata,
			},
		},
	})
	if err != nil {
		return err
	}

	commitResp, ok := resp.Value.(*gofkav1.Response_OffsetCommitResponse)
	if !ok {
		return fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	if !commitResp.OffsetCommitResponse.Success {
		return fmt.Errorf("offset commit failed: %s", commitResp.OffsetCommitResponse.Error)
	}
	return nil
}

// FetchOffset returns the last committed offset for a group/topic/partition,
// or -1 if none has been committed.
func (c *ClusterClient) FetchOffset(groupID, topic string, partition int32) (int64, error) {
	resp, err := c.roundTrip(&gofkav1.Request{
		Value: &gofkav1.Request_OffsetFetchRequest{
			OffsetFetchRequest: &gofkav1.OffsetFetchRequest{
				GroupId:   groupID,
				Topic:     topic,
				Partition: partition,
			},
		},
	})
	if err != nil {
		return -1, err
	}

	fetchResp, ok := resp.Value.(*gofkav1.Response_OffsetFetchResponse)
	if !ok {
		return -1, fmt.Errorf("unexpected response type: %T", resp.Value)
	}
	return fetchResp.OffsetFetchResponse.Offset, nil
}
