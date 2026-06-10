package connect_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prashanth8983/gofka/pkg/broker"
	"github.com/prashanth8983/gofka/pkg/connect"
)

// newTestBroker spins up a standalone broker (pattern borrowed from
// pkg/broker/replication_test.go) and waits for Raft leadership. Connect
// tests use client ports 10350+ (raft = port+10000).
func newTestBroker(t *testing.T, name string, port int) *broker.Broker {
	t.Helper()
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", port+10000)
	logDir := t.TempDir()
	raftDir := t.TempDir()

	b, err := broker.NewBroker(name, addr, logDir, raftAddr, raftDir)
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	if err := b.Start(true, []string{raftAddr}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { b.Stop() })

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if b.Consensus() != nil && b.Consensus().IsLeader() {
			return b
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("broker did not become Raft leader")
	return nil
}

func brokerAddr(port int) string { return fmt.Sprintf("127.0.0.1:%d", port) }

func mustCreateTopic(t *testing.T, b *broker.Broker, topic string, partitions int32) {
	t.Helper()
	if err := b.CreateTopicWithReplication(topic, partitions, 1); err != nil {
		t.Fatalf("create topic %s: %v", topic, err)
	}
}

func appendFile(t *testing.T, path, content string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	if _, err := f.WriteString(content); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

// waitTopicValues polls a topic's partition 0 until it holds at least want
// messages and returns them as strings.
func waitTopicValues(t *testing.T, b *broker.Broker, topic string, want int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last []string
	for time.Now().Before(deadline) {
		msgs, _, err := b.ConsumeBatch(topic, 0, 0, 1<<20)
		if err == nil {
			last = make([]string, len(msgs))
			for i, m := range msgs {
				last[i] = string(m)
			}
			if len(last) >= want {
				return last
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("topic %s: wanted %d messages, got %d: %v", topic, want, len(last), last)
	return nil
}

// waitFileLines polls a file until it contains at least want non-empty
// lines and returns them.
func waitFileLines(t *testing.T, path string, want int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lines []string
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil {
			lines = nil
			for _, l := range strings.Split(string(data), "\n") {
				if l != "" {
					lines = append(lines, l)
				}
			}
			if len(lines) >= want {
				return lines
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("file %s: wanted %d lines, got %d: %v", path, want, len(lines), lines)
	return nil
}

func assertStrings(t *testing.T, got, want []string, what string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s[%d] = %q, want %q (full: %v)", what, i, got[i], want[i], got)
		}
	}
}

// TestFileSourceToTopic: lines written to a file are published to a topic
// by the FileSourceConnector, in order.
func TestFileSourceToTopic(t *testing.T) {
	const port = 10350
	b := newTestBroker(t, "connect-src", port)
	mustCreateTopic(t, b, "fsrc-topic", 1)

	path := filepath.Join(t.TempDir(), "in.log")
	appendFile(t, path, "l1\nl2\nl3\n")

	w := connect.NewWorker(brokerAddr(port))
	w.RegisterSource(connect.NewFileSourceConnector("file-src", path, "fsrc-topic"), 50*time.Millisecond)
	if err := w.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer w.Close()

	got := waitTopicValues(t, b, "fsrc-topic", 3, 20*time.Second)
	assertStrings(t, got, []string{"l1", "l2", "l3"}, "fsrc-topic")

	// A trailing partial line (no '\n') must NOT be published yet.
	appendFile(t, path, "partial")
	time.Sleep(400 * time.Millisecond)
	if msgs, _, _ := b.ConsumeBatch("fsrc-topic", 0, 0, 1<<20); len(msgs) != 3 {
		t.Fatalf("partial line was published: topic has %d messages, want 3", len(msgs))
	}

	// Completing the line publishes it.
	appendFile(t, path, "\n")
	got = waitTopicValues(t, b, "fsrc-topic", 4, 20*time.Second)
	assertStrings(t, got, []string{"l1", "l2", "l3", "partial"}, "fsrc-topic")
}

// TestSourcePositionPersistsAcrossRestart: the worker stores the source's
// position in __gofka_connect_offsets; a fresh worker (fresh connector
// instance) restores it and publishes only NEW lines — no duplicates.
func TestSourcePositionPersistsAcrossRestart(t *testing.T) {
	const port = 10351
	b := newTestBroker(t, "connect-pos", port)
	mustCreateTopic(t, b, "pos-topic", 1)

	path := filepath.Join(t.TempDir(), "in.log")
	appendFile(t, path, "l1\nl2\nl3\n")

	w1 := connect.NewWorker(brokerAddr(port))
	w1.RegisterSource(connect.NewFileSourceConnector("pos-src", path, "pos-topic"), 50*time.Millisecond)
	if err := w1.Start(); err != nil {
		t.Fatalf("Start w1: %v", err)
	}
	waitTopicValues(t, b, "pos-topic", 3, 20*time.Second)
	if err := w1.Close(); err != nil {
		t.Fatalf("Close w1: %v", err)
	}

	// More lines while no worker is running.
	appendFile(t, path, "l4\nl5\n")

	// Fresh worker + fresh connector instance (position starts at 0 and must
	// be restored from the offsets topic, else l1..l3 would duplicate).
	w2 := connect.NewWorker(brokerAddr(port))
	w2.RegisterSource(connect.NewFileSourceConnector("pos-src", path, "pos-topic"), 50*time.Millisecond)
	if err := w2.Start(); err != nil {
		t.Fatalf("Start w2: %v", err)
	}
	defer w2.Close()

	got := waitTopicValues(t, b, "pos-topic", 5, 20*time.Second)
	assertStrings(t, got, []string{"l1", "l2", "l3", "l4", "l5"}, "pos-topic")

	// No duplicates may trickle in afterwards.
	time.Sleep(400 * time.Millisecond)
	if msgs, _, _ := b.ConsumeBatch("pos-topic", 0, 0, 1<<20); len(msgs) != 5 {
		t.Fatalf("duplicates after restart: topic has %d messages, want 5", len(msgs))
	}
}

// TestTopicToFileSink: produced records are appended to a file by the
// FileSinkConnector; Flush makes them durable before offsets commit.
func TestTopicToFileSink(t *testing.T) {
	const port = 10352
	b := newTestBroker(t, "connect-sink", port)
	mustCreateTopic(t, b, "sink-topic", 1)

	for _, v := range []string{"r1", "r2", "r3"} {
		if _, err := b.ProduceMessageToPartition("sink-topic", 0, []byte(v)); err != nil {
			t.Fatalf("produce %q: %v", v, err)
		}
	}

	path := filepath.Join(t.TempDir(), "out.log")
	w := connect.NewWorker(brokerAddr(port), connect.WithPollInterval(50*time.Millisecond))
	w.RegisterSink(connect.NewFileSinkConnector("file-sink", path), []string{"sink-topic"}, "sink-group")
	if err := w.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	got := waitFileLines(t, path, 3, 20*time.Second)
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	assertStrings(t, got, []string{"r1", "r2", "r3"}, "sink file")

	// File content survives worker shutdown (Flush fsynced it).
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read sink file: %v", err)
	}
	if string(data) != "r1\nr2\nr3\n" {
		t.Fatalf("sink file = %q, want %q", data, "r1\nr2\nr3\n")
	}
}

// TestSinkResumesFromCommittedOffset: after a worker restart the sink
// resumes from the committed consumer-group offset — old records are not
// re-written, new ones are appended exactly once each.
func TestSinkResumesFromCommittedOffset(t *testing.T) {
	const port = 10353
	b := newTestBroker(t, "connect-resume", port)
	mustCreateTopic(t, b, "resume-topic", 1)

	for _, v := range []string{"r1", "r2", "r3"} {
		if _, err := b.ProduceMessageToPartition("resume-topic", 0, []byte(v)); err != nil {
			t.Fatalf("produce %q: %v", v, err)
		}
	}

	path := filepath.Join(t.TempDir(), "out.log")

	w1 := connect.NewWorker(brokerAddr(port), connect.WithPollInterval(50*time.Millisecond))
	w1.RegisterSink(connect.NewFileSinkConnector("resume-sink", path), []string{"resume-topic"}, "resume-group")
	if err := w1.Start(); err != nil {
		t.Fatalf("Start w1: %v", err)
	}
	waitFileLines(t, path, 3, 20*time.Second)
	if err := w1.Close(); err != nil {
		t.Fatalf("Close w1: %v", err)
	}

	// More records while no worker is running.
	for _, v := range []string{"r4", "r5"} {
		if _, err := b.ProduceMessageToPartition("resume-topic", 0, []byte(v)); err != nil {
			t.Fatalf("produce %q: %v", v, err)
		}
	}

	// Fresh worker + fresh connector, same group: must resume at offset 3.
	w2 := connect.NewWorker(brokerAddr(port), connect.WithPollInterval(50*time.Millisecond))
	w2.RegisterSink(connect.NewFileSinkConnector("resume-sink", path), []string{"resume-topic"}, "resume-group")
	if err := w2.Start(); err != nil {
		t.Fatalf("Start w2: %v", err)
	}

	got := waitFileLines(t, path, 5, 20*time.Second)
	if err := w2.Close(); err != nil {
		t.Fatalf("Close w2: %v", err)
	}
	assertStrings(t, got, []string{"r1", "r2", "r3", "r4", "r5"}, "resumed sink file")
}
