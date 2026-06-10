package broker

import (
	"sort"
	"strings"
	"testing"
	"time"
)

// --- helpers -----------------------------------------------------------

// ownerMap inverts an assignment map into partition -> memberID.
func ownerMap(t *testing.T, assignments map[string][]int32) map[int32]string {
	t.Helper()
	owners := make(map[int32]string)
	for member, parts := range assignments {
		for _, p := range parts {
			if prev, dup := owners[p]; dup {
				t.Fatalf("partition %d assigned to both %s and %s", p, prev, member)
			}
			owners[p] = member
		}
	}
	return owners
}

// movedCount counts partitions whose owner changed between two assignments
// (only partitions present in both are considered).
func movedCount(t *testing.T, before, after map[string][]int32) int {
	t.Helper()
	b := ownerMap(t, before)
	a := ownerMap(t, after)
	moved := 0
	for p, ownerBefore := range b {
		if ownerAfter, ok := a[p]; ok && ownerAfter != ownerBefore {
			moved++
		}
	}
	return moved
}

// assertBalanced asserts max-min member partition counts differ by at most 1
// and that exactly the expected members are present.
func assertBalanced(t *testing.T, assignments map[string][]int32, wantMembers []string) {
	t.Helper()
	if len(assignments) != len(wantMembers) {
		t.Fatalf("assignment has %d members, want %d (%v)", len(assignments), len(wantMembers), assignments)
	}
	min, max := 1<<30, -1
	for _, m := range wantMembers {
		parts, ok := assignments[m]
		if !ok {
			t.Fatalf("member %s missing from assignments %v", m, assignments)
		}
		if len(parts) < min {
			min = len(parts)
		}
		if len(parts) > max {
			max = len(parts)
		}
	}
	if max-min > 1 {
		t.Fatalf("unbalanced assignment (max %d, min %d): %v", max, min, assignments)
	}
}

// assertCoversAll asserts every partition 0..n-1 is assigned exactly once.
func assertCoversAll(t *testing.T, assignments map[string][]int32, n int) {
	t.Helper()
	owners := ownerMap(t, assignments)
	if len(owners) != n {
		t.Fatalf("expected %d partitions assigned, got %d: %v", n, len(owners), assignments)
	}
	for p := int32(0); p < int32(n); p++ {
		if _, ok := owners[p]; !ok {
			t.Fatalf("partition %d unassigned: %v", p, assignments)
		}
	}
}

// subset reports whether every element of small is contained in big.
func subset(small, big []int32) bool {
	set := make(map[int32]bool, len(big))
	for _, p := range big {
		set[p] = true
	}
	for _, p := range small {
		if !set[p] {
			return false
		}
	}
	return true
}

func waitForPartitions(t *testing.T, b *Broker, topic string, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(b.GetPartitions(topic)) == n {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("topic %s never reached %d partitions", topic, n)
}

// --- tests --------------------------------------------------------------

// TestCooperativeStickyRebalance drives three sequential joins and one leave
// on a 6-partition topic and asserts, after every rebalance:
//   - balance: member partition counts differ by at most 1;
//   - minimal movement: when the third member joins, at most 2 partitions
//     change hands (the optimal sticky assignor moves exactly 2 of 6);
//   - on leave, survivors keep ALL of their previous partitions.
func TestCooperativeStickyRebalance(t *testing.T) {
	b := newTestBroker(t, "coop-broker", 9750)
	const topic = "coop-topic"
	const groupID = "coop-group"
	if err := b.CreateTopic(topic, 6); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	waitForPartitions(t, b, topic, 6)

	coord := b.GetConsumerGroupCoordinator()

	join := func(member string) {
		t.Helper()
		if _, err := coord.joinGroupInternal(groupID, member, "cid-"+member, "host", "", 30000, []string{topic}); err != nil {
			t.Fatalf("join %s: %v", member, err)
		}
	}
	syncAll := func() map[string][]int32 {
		t.Helper()
		g, err := coord.GetGroupInternal(groupID)
		if err != nil {
			t.Fatalf("GetGroupInternal: %v", err)
		}
		g.mu.RLock()
		gen := g.Generation
		g.mu.RUnlock()
		if _, err := coord.syncGroupLocal(groupID, g.GetLeaderID(), gen); err != nil {
			t.Fatalf("syncGroupLocal: %v", err)
		}
		return g.GetAssignments()
	}

	// Member 1 joins: owns everything.
	join("m1")
	a1 := syncAll()
	assertBalanced(t, a1, []string{"m1"})
	assertCoversAll(t, a1, 6)
	if len(a1["m1"]) != 6 {
		t.Fatalf("m1 should own all 6 partitions, got %v", a1["m1"])
	}

	// Member 2 joins: 3/3 split, m1 retains a subset of what it had.
	join("m2")
	a2 := syncAll()
	assertBalanced(t, a2, []string{"m1", "m2"})
	assertCoversAll(t, a2, 6)
	if !subset(a2["m1"], a1["m1"]) {
		t.Fatalf("m1's retained partitions %v are not a subset of its previous %v", a2["m1"], a1["m1"])
	}
	if moved := movedCount(t, a1, a2); moved != 3 {
		t.Fatalf("m2 join moved %d partitions, want exactly 3", moved)
	}

	// Member 3 joins: 2/2/2 split; movement minimality — only 2 partitions
	// may change hands (one stolen from each incumbent), so the partitions
	// retained by m1 and m2 are supersets of any optimal sticky retention.
	join("m3")
	a3 := syncAll()
	assertBalanced(t, a3, []string{"m1", "m2", "m3"})
	assertCoversAll(t, a3, 6)
	if !subset(a3["m1"], a2["m1"]) {
		t.Fatalf("m1 gained partitions it did not own: %v -> %v", a2["m1"], a3["m1"])
	}
	if !subset(a3["m2"], a2["m2"]) {
		t.Fatalf("m2 gained partitions it did not own: %v -> %v", a2["m2"], a3["m2"])
	}
	if moved := movedCount(t, a2, a3); moved > 2 {
		t.Fatalf("m3 join moved %d partitions, want at most 2", moved)
	}

	// Member 2 leaves: its partitions redistribute; m1 and m3 keep ALL theirs.
	if err := coord.leaveGroupLocal(groupID, "m2"); err != nil {
		t.Fatalf("leave m2: %v", err)
	}
	a4 := syncAll()
	assertBalanced(t, a4, []string{"m1", "m3"})
	assertCoversAll(t, a4, 6)
	if !subset(a3["m1"], a4["m1"]) {
		t.Fatalf("m1 lost partitions on m2's leave: had %v, now %v", a3["m1"], a4["m1"])
	}
	if !subset(a3["m3"], a4["m3"]) {
		t.Fatalf("m3 lost partitions on m2's leave: had %v, now %v", a3["m3"], a4["m3"])
	}
}

// TestCooperativeStickyDeterministic asserts the assignor produces sorted,
// repeatable output for identical inputs.
func TestCooperativeStickyDeterministic(t *testing.T) {
	b := newTestBroker(t, "coop-det-broker", 9752)
	const topic = "coop-det-topic"
	const groupID = "coop-det-group"
	if err := b.CreateTopic(topic, 5); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	waitForPartitions(t, b, topic, 5)

	coord := b.GetConsumerGroupCoordinator()
	for _, m := range []string{"mB", "mA"} {
		if _, err := coord.joinGroupInternal(groupID, m, "cid", "host", "", 30000, []string{topic}); err != nil {
			t.Fatalf("join %s: %v", m, err)
		}
	}
	g, err := coord.GetGroupInternal(groupID)
	if err != nil {
		t.Fatalf("GetGroupInternal: %v", err)
	}
	g.mu.RLock()
	gen := g.Generation
	g.mu.RUnlock()
	if _, err := coord.syncGroupLocal(groupID, "mA", gen); err != nil {
		t.Fatalf("sync: %v", err)
	}
	a := g.GetAssignments()
	assertBalanced(t, a, []string{"mA", "mB"})
	assertCoversAll(t, a, 5)
	for member, parts := range a {
		if !sort.SliceIsSorted(parts, func(i, j int) bool { return parts[i] < parts[j] }) {
			t.Fatalf("member %s partition list not sorted: %v", member, parts)
		}
	}
}

// TestHeartbeatRebalanceSignaling exercises the heartbeat error contract:
//   - stale generation  -> error prefixed with ErrRebalanceInProgress;
//   - current generation during preparing_rebalance -> same prefix;
//   - current generation while stable -> nil.
func TestHeartbeatRebalanceSignaling(t *testing.T) {
	b := newTestBroker(t, "hb-sig-broker", 9751)
	const topic = "hb-sig-topic"
	const groupID = "hb-sig-group"
	if err := b.CreateTopic(topic, 3); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	waitForPartitions(t, b, topic, 3)

	coord := b.GetConsumerGroupCoordinator()
	if _, err := coord.joinGroupInternal(groupID, "m1", "cid", "host", "", 30000, []string{topic}); err != nil {
		t.Fatalf("join m1: %v", err)
	}

	// The join put the group in preparing_rebalance at generation 1: even a
	// current-generation heartbeat must report the rebalance.
	err := coord.heartbeatLocal(groupID, "m1", 1)
	if err == nil || !strings.HasPrefix(err.Error(), ErrRebalanceInProgress) {
		t.Fatalf("heartbeat during preparing_rebalance: got %v, want prefix %q", err, ErrRebalanceInProgress)
	}

	// Sync completes the rebalance; stable + current generation -> nil.
	if _, err := coord.syncGroupLocal(groupID, "m1", 1); err != nil {
		t.Fatalf("sync: %v", err)
	}
	if err := coord.heartbeatLocal(groupID, "m1", 1); err != nil {
		t.Fatalf("heartbeat stable+current: got %v, want nil", err)
	}

	// Stale generation while stable -> prefix error with the generations.
	err = coord.heartbeatLocal(groupID, "m1", 0)
	if err == nil || !strings.HasPrefix(err.Error(), ErrRebalanceInProgress) {
		t.Fatalf("heartbeat stale generation: got %v, want prefix %q", err, ErrRebalanceInProgress)
	}
	if !strings.Contains(err.Error(), "expected 1, got 0") {
		t.Fatalf("stale-generation error should carry generations, got %q", err.Error())
	}

	// A new member joins -> generation 2, preparing_rebalance. m1 heartbeating
	// with the CURRENT generation must still get the rebalance signal so it
	// re-syncs promptly.
	if _, err := coord.joinGroupInternal(groupID, "m2", "cid", "host", "", 30000, []string{topic}); err != nil {
		t.Fatalf("join m2: %v", err)
	}
	err = coord.heartbeatLocal(groupID, "m1", 2)
	if err == nil || !strings.HasPrefix(err.Error(), ErrRebalanceInProgress) {
		t.Fatalf("heartbeat current gen during rebalance: got %v, want prefix %q", err, ErrRebalanceInProgress)
	}

	// Unknown member stays a plain error (no rebalance prefix).
	err = coord.heartbeatLocal(groupID, "ghost", 2)
	if err == nil || strings.HasPrefix(err.Error(), ErrRebalanceInProgress) {
		t.Fatalf("unknown member: got %v, want non-rebalance error", err)
	}
}
