// End-to-end exactly-once-semantics (EOS) pipeline test: a 3-broker cluster,
// a read_committed client consumer on a source topic, a client
// TransactionalProducer writing transformed records to a sink topic, and
// consumer-group offsets committed inside the transaction
// (SendOffsetsToTransaction). A simulated crash (mid-batch abort followed by
// reprocessing) must produce neither duplicates nor gaps in the sink.
//
// Port base 10500 (client 10500/10510/10520, raft +10000).
package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/pkg/client"
)

// subscribeRetry joins the consumer group, retrying while the internal
// offsets topic is still being provisioned (its partition leaders are
// elected asynchronously right after cluster formation).
func subscribeRetry(t *testing.T, c *client.Consumer, topic string) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		err := c.Subscribe(topic)
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Subscribe(%s) still failing at deadline: %v", topic, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func TestEOSPipelineExactlyOnce(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping EOS integration test in -short mode")
	}

	const (
		basePort = 10500
		srcTopic = "eos-src"
		sinkTop  = "eos-sink"
		group    = "eos-pipeline-group"
		txnID    = "eos-pipeline-txn"
		total    = 10
	)
	transform := func(v string) string { return "OUT:" + strings.ToUpper(v) }

	c := StartCluster(t, 3, basePort)
	c.WaitForBrokersRegistered(3, 30*time.Second)

	c.CreateTopic(srcTopic, 1, 3, 60*time.Second)
	c.CreateTopic(sinkTop, 1, 3, 60*time.Second)
	srcLeader := c.WaitForPartitionLeader(srcTopic, 0, 30*time.Second)
	c.WaitForPartitionLeader(sinkTop, 0, 30*time.Second)

	// Seed the source with 10 records, fully replicated (acks=-1).
	inputs := make([]string, total)
	for i := range inputs {
		inputs[i] = fmt.Sprintf("in-%02d", i)
	}
	c.ProduceAcksAll(srcLeader, srcTopic, 0, inputs, 60*time.Second)

	// The pipeline talks to broker 0 regardless of where partitions are led:
	// metadata routing (producer) and coordinator proxying (txn/group
	// requests) must take care of the rest.
	cc := client.NewClusterClient(c.addr(0), 10*time.Second)
	defer cc.Close()

	consumer := client.NewConsumer(cc, &client.ConsumerConfig{
		GroupID:       group,
		Topic:         srcTopic,
		AutoCommit:    false, // offsets travel inside the transaction
		Timeout:       10 * time.Second,
		BatchSize:     100,
		PollTimeout:   200 * time.Millisecond,
		ReadCommitted: true,
	})
	defer consumer.Close()
	subscribeRetry(t, consumer, srcTopic)

	producer, err := client.NewTransactionalProducer(cc, &client.TxnProducerConfig{
		TransactionalID:    txnID,
		TransactionTimeout: 60 * time.Second,
		ProducerConfig: client.ProducerConfig{
			Acks:    -1,
			Timeout: 15 * time.Second,
			Retries: 5,
		},
	})
	if err != nil {
		t.Fatalf("NewTransactionalProducer: %v", err)
	}
	defer producer.Close()
	// The __gofka_txn topic is provisioned lazily on first use; retry while
	// its partition leaders are still being elected.
	initDeadline := time.Now().Add(60 * time.Second)
	for {
		err := producer.InitTransactions()
		if err == nil {
			break
		}
		if time.Now().After(initDeadline) {
			t.Fatalf("InitTransactions still failing at deadline: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}

	// rewind resets the consumer to the last committed offsets so an aborted
	// batch is re-processed from scratch (what a restarted process would do).
	rewind := func(partitions map[int32]bool) {
		for p := range partitions {
			committed, err := cc.FetchOffset(group, srcTopic, p)
			if err != nil || committed < 0 {
				committed = 0
			}
			consumer.SetPartitionOffset(p, committed)
		}
	}

	// Process the stream in transactional batches. Exactly once — on the
	// first batch — simulate a crash by aborting mid-batch after producing
	// part of the output, then rewind and re-run.
	abortedOnce := false
	processed := 0
	deadline := time.Now().Add(120 * time.Second)
	for processed < total {
		if time.Now().After(deadline) {
			t.Fatalf("pipeline did not process %d records in time (processed %d)", total, processed)
		}

		records, err := consumer.Poll()
		if err != nil || len(records) == 0 {
			continue
		}

		if err := producer.BeginTransaction(); err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}

		if !abortedOnce {
			// Crash simulation: produce only part of the batch, then abort.
			abortedOnce = true
			n := len(records)/2 + 1
			for _, r := range records[:n] {
				if _, err := producer.Produce(sinkTop, nil, []byte(transform(string(r.Value)))); err != nil {
					t.Fatalf("Produce (doomed batch): %v", err)
				}
			}
			if err := producer.AbortTransaction(); err != nil {
				t.Fatalf("AbortTransaction: %v", err)
			}
			parts := make(map[int32]bool)
			for _, r := range records {
				parts[r.Partition] = true
			}
			rewind(parts)
			t.Logf("aborted mid-batch after %d/%d records; re-running batch", n, len(records))
			continue
		}

		// Normal path: transform every record, stage the consumer offsets,
		// commit everything atomically.
		offsets := map[string]map[int32]int64{srcTopic: {}}
		for _, r := range records {
			if _, err := producer.Produce(sinkTop, nil, []byte(transform(string(r.Value)))); err != nil {
				t.Fatalf("Produce: %v", err)
			}
			offsets[srcTopic][r.Partition] = consumer.GetPartitionOffset(r.Partition)
		}
		if err := producer.SendOffsetsToTransaction(group, offsets); err != nil {
			t.Fatalf("SendOffsetsToTransaction: %v", err)
		}
		if err := producer.CommitTransaction(); err != nil {
			t.Fatalf("CommitTransaction: %v", err)
		}
		processed += len(records)
		t.Logf("committed batch of %d (total %d/%d)", len(records), processed, total)
	}

	// --- Verification -----------------------------------------------------

	// The committed group offset must be exactly 10: the pipeline's position
	// moved atomically with its output.
	waitDeadline := time.Now().Add(30 * time.Second)
	var committed int64
	for time.Now().Before(waitDeadline) {
		committed, err = cc.FetchOffset(group, srcTopic, 0)
		if err == nil && committed == total {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if committed != total {
		t.Errorf("committed group offset = %d, want %d", committed, total)
	}

	// The sink must contain exactly the 10 transformed records — none of the
	// aborted attempt's output, no duplicates, nothing missing.
	verify := client.NewConsumer(cc, &client.ConsumerConfig{
		GroupID:       "eos-verify-group",
		Topic:         sinkTop,
		AutoCommit:    false,
		Timeout:       10 * time.Second,
		BatchSize:     100,
		PollTimeout:   200 * time.Millisecond,
		ReadCommitted: true,
	})
	defer verify.Close()
	subscribeRetry(t, verify, sinkTop)

	seen := make(map[string]int)
	count := 0
	verifyDeadline := time.Now().Add(60 * time.Second)
	for count < total && time.Now().Before(verifyDeadline) {
		records, err := verify.Poll()
		if err != nil {
			continue
		}
		for _, r := range records {
			seen[string(r.Value)]++
			count++
		}
	}
	// Keep polling a little longer to catch any duplicate deliveries that
	// would arrive after the expected 10 records.
	extra := time.Now().Add(3 * time.Second)
	for time.Now().Before(extra) {
		records, err := verify.Poll()
		if err != nil {
			continue
		}
		for _, r := range records {
			seen[string(r.Value)]++
			count++
		}
	}

	if count != total {
		t.Errorf("sink delivered %d records, want exactly %d (seen: %v)", count, total, seen)
	}
	for _, in := range inputs {
		want := transform(in)
		if seen[want] != 1 {
			t.Errorf("sink record %q seen %d times, want exactly 1", want, seen[want])
		}
	}
	if len(seen) != total {
		t.Errorf("sink contains %d distinct values, want %d: %v", len(seen), total, seen)
	}
}
