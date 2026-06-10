// eos-pipeline demonstrates Gofka's exactly-once consume-transform-produce
// pattern: a read_committed consumer reads from a source topic, a
// TransactionalProducer writes the transformed records to a sink topic, and
// the consumer group offsets are committed INSIDE the same transaction
// (SendOffsetsToTransaction). Either the whole batch — output records and
// input offsets — commits atomically, or none of it does.
//
// Usage:
//
//	go run ./examples/eos-pipeline \
//	  -broker 127.0.0.1:9092 \
//	  -source events -sink events-upper \
//	  -group eos-pipeline -txn-id eos-pipeline-1
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prashanth8983/gofka/pkg/client"
)

func main() {
	broker := flag.String("broker", "127.0.0.1:9092", "broker address (host:port)")
	source := flag.String("source", "events", "source topic to consume")
	sink := flag.String("sink", "events-upper", "sink topic for transformed records")
	group := flag.String("group", "eos-pipeline", "consumer group whose offsets are committed transactionally")
	txnID := flag.String("txn-id", "eos-pipeline-1", "transactional id (stable across restarts)")
	flag.Parse()

	cc := client.NewClusterClient(*broker, 10*time.Second)
	defer cc.Close()

	// Make sure both topics exist (idempotent).
	if _, err := cc.CreateTopic(*source, 1, 1); err != nil {
		log.Fatalf("create source topic: %v", err)
	}
	if _, err := cc.CreateTopic(*sink, 1, 1); err != nil {
		log.Fatalf("create sink topic: %v", err)
	}

	// read_committed: never see records of open or aborted transactions —
	// including our own output if this pipeline is ever chained.
	consumer := client.NewConsumer(cc, &client.ConsumerConfig{
		GroupID:       *group,
		Topic:         *source,
		AutoCommit:    false, // offsets are committed inside the transaction
		Timeout:       10 * time.Second,
		BatchSize:     100,
		PollTimeout:   250 * time.Millisecond,
		ReadCommitted: true,
	})
	defer consumer.Close()
	if err := consumer.Subscribe(*source); err != nil {
		log.Fatalf("subscribe %s: %v", *source, err)
	}

	producer, err := client.NewTransactionalProducer(cc, &client.TxnProducerConfig{
		TransactionalID:    *txnID,
		TransactionTimeout: 60 * time.Second,
		ProducerConfig: client.ProducerConfig{
			Acks:    -1, // EOS output should survive leader failover
			Timeout: 15 * time.Second,
			Retries: 5,
		},
	})
	if err != nil {
		log.Fatalf("new transactional producer: %v", err)
	}
	defer producer.Close()

	// One InitTransactions per process: fences any zombie instance that is
	// still running with the same transactional id.
	if err := producer.InitTransactions(); err != nil {
		log.Fatalf("init transactions: %v", err)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	fmt.Printf("eos-pipeline: %s -> %s (group=%s, txn-id=%s)\n", *source, *sink, *group, *txnID)

	for {
		select {
		case <-stop:
			fmt.Println("shutting down")
			return
		default:
		}

		records, err := consumer.Poll()
		if err != nil {
			log.Printf("poll: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if len(records) == 0 {
			continue
		}

		// One transaction per polled batch.
		if err := producer.BeginTransaction(); err != nil {
			log.Fatalf("begin transaction: %v", err)
		}

		offsets := map[string]map[int32]int64{*source: {}}
		failed := false
		for _, r := range records {
			transformed := strings.ToUpper(string(r.Value))
			if _, err := producer.Produce(*sink, nil, []byte(transformed)); err != nil {
				log.Printf("produce to %s: %v — aborting batch", *sink, err)
				failed = true
				break
			}
			// Stage the consumer's next-to-read offset for the record's
			// partition (matches what CommitOffset would commit).
			offsets[*source][r.Partition] = consumer.GetPartitionOffset(r.Partition)
		}

		if failed {
			if err := producer.AbortTransaction(); err != nil {
				log.Fatalf("abort transaction: %v", err)
			}
			// Rewind the consumer to the committed offsets so the batch is
			// re-processed from scratch.
			for p := range offsets[*source] {
				committed, err := cc.FetchOffset(*group, *source, p)
				if err != nil || committed < 0 {
					committed = 0
				}
				consumer.SetPartitionOffset(p, committed)
			}
			continue
		}

		if err := producer.SendOffsetsToTransaction(*group, offsets); err != nil {
			log.Printf("send offsets: %v — aborting batch", err)
			if err := producer.AbortTransaction(); err != nil {
				log.Fatalf("abort transaction: %v", err)
			}
			continue
		}
		if err := producer.CommitTransaction(); err != nil {
			log.Fatalf("commit transaction: %v", err)
		}
		fmt.Printf("committed batch of %d records (offsets %v)\n", len(records), offsets[*source])
	}
}
