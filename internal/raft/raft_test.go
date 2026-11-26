package raft

import (
	"testing"
)

func newDeterministicCluster() *Cluster {
	return NewCluster(ClusterConfig{
		HeartbeatInterval: 2,
		ElectionMin:       10,
		ElectionMax:       16,
		InitialElectionTimeouts: map[string]int{
			"node-1": 4,
			"node-2": 10,
			"node-3": 14,
		},
		Seed: 42,
	})
}

func tickCluster(c *Cluster, n int) {
	for range n {
		c.Tick()
	}
}

func findLeader(c *Cluster) (NodeSnapshot, bool) {
	snap := c.Snapshot()
	for _, n := range snap.Nodes {
		if n.ID == snap.LeaderID && snap.LeaderID != "" {
			return n, true
		}
	}
	return NodeSnapshot{}, false
}

func countRoles(snap ClusterSnapshot) (leaders, candidates, followers int) {
	for _, n := range snap.Nodes {
		switch n.Role {
		case Leader:
			leaders++
		case Candidate:
			candidates++
		case Follower:
			followers++
		}
	}
	return
}

func assertLogsEqual(t *testing.T, a, b []LogEntry) {
	t.Helper()
	if len(a) != len(b) {
		t.Fatalf("log length mismatch: %d vs %d (%v vs %v)", len(a), len(b), a, b)
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("log entry mismatch at %d: %+v vs %+v", i, a[i], b[i])
		}
	}
}

func TestLeaderElection(t *testing.T) {
	c := newDeterministicCluster()

	tickCluster(c, 4)
	snap := c.Snapshot()
	leaders, candidates, followers := countRoles(snap)
	if leaders != 1 || candidates != 0 || followers != 2 {
		t.Fatalf("expected 1 leader, 0 candidates, 2 followers; got %d/%d/%d (%+v)", leaders, candidates, followers, snap.Nodes)
	}
	if snap.LeaderID != "node-1" {
		t.Fatalf("expected node-1 to win Term 1 election, got %q", snap.LeaderID)
	}
	for _, n := range snap.Nodes {
		if n.Term != 1 {
			t.Fatalf("expected node %s at term 1, got %d", n.ID, n.Term)
		}
	}

	// Sustained heartbeats must keep node-1 as stable leader without spurious elections.
	tickCluster(c, 40)
	snap = c.Snapshot()
	if snap.LeaderID != "node-1" {
		t.Fatalf("expected node-1 to remain leader, got %q", snap.LeaderID)
	}
	for _, n := range snap.Nodes {
		if n.Term != 1 {
			t.Fatalf("expected term to stay 1 under steady heartbeats, got %d on %s", n.Term, n.ID)
		}
	}
}

func TestLeaderReelectionAndStaleLeaderStepDown(t *testing.T) {
	c := newDeterministicCluster()
	tickCluster(c, 4)

	if snap := c.Snapshot(); snap.LeaderID != "node-1" {
		t.Fatalf("expected node-1 to lead initially, got %q", snap.LeaderID)
	}

	c.Transport().Isolate("node-1")

	var newLeader NodeSnapshot
	elected := false
	for range 40 {
		c.Tick()
		for _, n := range c.Snapshot().Nodes {
			if n.ID != "node-1" && n.Role == Leader && n.Term == 2 {
				newLeader = n
				elected = true
				break
			}
		}
		if elected {
			break
		}
	}
	if !elected {
		t.Fatalf("expected remaining 2 nodes to elect a Term 2 leader; state=%+v", c.Snapshot().Nodes)
	}

	// Reconnect node-1; it must step down to Follower at Term 2 upon receiving heartbeats.
	c.Transport().HealAll()
	tickCluster(c, 6)

	oldLeaderSnap := c.Node("node-1").Snapshot()
	if oldLeaderSnap.Role != Follower || oldLeaderSnap.Term != newLeader.Term {
		t.Fatalf("expected old leader node-1 to step down to Follower at term %d, got %+v", newLeader.Term, oldLeaderSnap)
	}
	if snap := c.Snapshot(); snap.LeaderID != newLeader.ID {
		t.Fatalf("expected cluster leader %q, got %q", newLeader.ID, snap.LeaderID)
	}
}

func TestMajorityCommitAdvancement(t *testing.T) {
	c := newDeterministicCluster()
	tickCluster(c, 4)

	e1, leader1, err := c.SubmitCommand("set a=1")
	if err != nil {
		t.Fatalf("SubmitCommand 1 failed: %v", err)
	}
	e2, leader2, err := c.SubmitCommand("set b=2")
	if err != nil {
		t.Fatalf("SubmitCommand 2 failed: %v", err)
	}
	if leader1 != "node-1" || leader2 != "node-1" || e1.Index != 1 || e2.Index != 2 {
		t.Fatalf("unexpected proposal metadata: e1=%+v (%s), e2=%+v (%s)", e1, leader1, e2, leader2)
	}

	// Allow leader heartbeats to distribute updated LeaderCommit to followers.
	tickCluster(c, 6)
	snap := c.Snapshot()
	for _, n := range snap.Nodes {
		if n.CommitIndex != 2 || n.LastApplied != 2 {
			t.Fatalf("node %s expected commitIndex=2, lastApplied=2; got commit=%d applied=%d", n.ID, n.CommitIndex, n.LastApplied)
		}
		assertLogsEqual(t, snap.Nodes[0].Log, n.Log)
	}

	// Isolate 1 follower: 2/3 majority must still replicate and commit.
	c.Transport().Isolate("node-3")
	if _, _, err := c.SubmitCommand("set c=3"); err != nil {
		t.Fatalf("SubmitCommand 3 failed: %v", err)
	}
	tickCluster(c, 6)

	if n1 := c.Node("node-1").Snapshot(); n1.CommitIndex != 3 {
		t.Fatalf("expected leader commitIndex=3 with 2/3 majority, got %d", n1.CommitIndex)
	}
	if n2 := c.Node("node-2").Snapshot(); n2.CommitIndex != 3 {
		t.Fatalf("expected connected follower commitIndex=3, got %d", n2.CommitIndex)
	}
	if n3 := c.Node("node-3").Snapshot(); n3.CommitIndex != 2 || len(n3.Log) != 2 {
		t.Fatalf("expected isolated node-3 to stay at commitIndex=2, len=2; got commit=%d len=%d", n3.CommitIndex, len(n3.Log))
	}

	// Heal, wait for catch-up, then isolate the leader alone: 1/3 minority must NOT commit.
	c.Transport().HealAll()
	tickCluster(c, 6)
	if n3 := c.Node("node-3").Snapshot(); n3.CommitIndex != 3 || len(n3.Log) != 3 {
		t.Fatalf("expected node-3 to catch up to commitIndex=3; got commit=%d len=%d", n3.CommitIndex, len(n3.Log))
	}

	leaderNode := c.Node("node-1")
	c.Transport().Isolate("node-1")
	if _, err := leaderNode.Propose("minority-only"); err != nil {
		t.Fatalf("minority Propose failed: %v", err)
	}
	tickCluster(c, 6)

	if snap := leaderNode.Snapshot(); snap.CommitIndex != 3 {
		t.Fatalf("isolated minority leader must not advance commitIndex past 3, got %d", snap.CommitIndex)
	}
}

func TestLogConflictTruncationAndCatchUp(t *testing.T) {
	c := newDeterministicCluster()
	tickCluster(c, 4)

	if _, _, err := c.SubmitCommand("cmd-1"); err != nil {
		t.Fatalf("SubmitCommand failed: %v", err)
	}
	tickCluster(c, 6)

	// Isolate node-1 and append an uncommitted stale entry at index 2, term 1.
	c.Transport().Isolate("node-1")
	if _, err := c.Node("node-1").Propose("stale-uncommitted"); err != nil {
		t.Fatalf("Propose on isolated node-1 failed: %v", err)
	}

	// Elect a Term 2 leader among node-2 and node-3.
	var newLeaderID string
	for range 40 {
		c.Tick()
		for _, n := range c.Snapshot().Nodes {
			if n.ID != "node-1" && n.Role == Leader && n.Term == 2 {
				newLeaderID = n.ID
				break
			}
		}
		if newLeaderID != "" {
			break
		}
	}
	if newLeaderID == "" {
		t.Fatalf("failed to elect Term 2 leader")
	}

	if _, _, err := c.SubmitCommand("term2-cmd-2"); err != nil {
		t.Fatalf("SubmitCommand term2-cmd-2 failed: %v", err)
	}
	if _, _, err := c.SubmitCommand("term2-cmd-3"); err != nil {
		t.Fatalf("SubmitCommand term2-cmd-3 failed: %v", err)
	}
	tickCluster(c, 6)

	// Reconnect node-1 and let the Term 2 leader back up nextIndex and overwrite conflict.
	c.Transport().HealAll()
	tickCluster(c, 15)

	want := []LogEntry{
		{Index: 1, Term: 1, Command: "cmd-1"},
		{Index: 2, Term: 2, Command: "term2-cmd-2"},
		{Index: 3, Term: 2, Command: "term2-cmd-3"},
	}

	snap := c.Snapshot()
	for _, n := range snap.Nodes {
		if n.CommitIndex != 3 {
			t.Fatalf("node %s expected commitIndex=3, got %d", n.ID, n.CommitIndex)
		}
		assertLogsEqual(t, want, n.Log)
	}
}

func TestPrevTermEntryNotCommittedAlone(t *testing.T) {
	// Reproduces Raft paper Figure 8 / Section 5.4.2:
	// An entry from a previous term must NOT be committed by replica count alone
	// until an entry from the leader's current term is committed.
	c := newDeterministicCluster()
	tickCluster(c, 4) // node-1 becomes Term 1 leader.

	// Isolate node-1 and append an uncommitted Term 1 entry at index 1.
	c.Transport().Isolate("node-1")
	if _, err := c.Node("node-1").Propose("term1-entry"); err != nil {
		t.Fatalf("Propose on node-1 failed: %v", err)
	}

	// Let node-2 / node-3 elect a Term 2 leader with an empty log.
	var term2LeaderID, otherID string
	for range 40 {
		c.Tick()
		for _, n := range c.Snapshot().Nodes {
			if n.ID != "node-1" && n.Role == Leader && n.Term == 2 {
				term2LeaderID = n.ID
			}
		}
		if term2LeaderID != "" {
			break
		}
	}
	if term2LeaderID == "" {
		t.Fatalf("failed to elect Term 2 leader")
	}
	if term2LeaderID == "node-2" {
		otherID = "node-3"
	} else {
		otherID = "node-2"
	}

	// Isolate the Term 2 leader, reconnect node-1 and otherID.
	c.Transport().HealAll()
	c.Transport().Isolate(term2LeaderID)

	// Wait for node-1 to win election over otherID (since node-1 has log term 1 > 0)
	// and replicate index 1 (Term 1) to otherID.
	replicated := false
	for range 80 {
		c.Tick()
		n1 := c.Node("node-1").Snapshot()
		other := c.Node(otherID).Snapshot()
		if n1.Role == Leader && n1.Term >= 3 && len(other.Log) == 1 {
			replicated = true
			break
		}
	}
	if !replicated {
		t.Fatalf("expected node-1 to win election (>=Term 3) and replicate term1-entry to %s; node-1=%+v other=%+v",
			otherID, c.Node("node-1").Snapshot(), c.Node(otherID).Snapshot())
	}

	// Extra ticks to ensure commitIndex would have advanced if Section 5.4.2 were violated.
	tickCluster(c, 8)
	n1 := c.Node("node-1").Snapshot()
	other := c.Node(otherID).Snapshot()
	if n1.CommitIndex != 0 || other.CommitIndex != 0 {
		t.Fatalf("Section 5.4.2 violated: old-term entry committed without current-term entry (node-1 commit=%d, other commit=%d)",
			n1.CommitIndex, other.CommitIndex)
	}

	// Appending and replicating a current-term entry must commit both index 1 and index 2.
	if _, _, err := c.SubmitCommand("current-term-entry"); err != nil {
		t.Fatalf("SubmitCommand failed: %v", err)
	}
	tickCluster(c, 8)

	n1 = c.Node("node-1").Snapshot()
	other = c.Node(otherID).Snapshot()
	if n1.CommitIndex != 2 || other.CommitIndex != 2 {
		t.Fatalf("expected commitIndex=2 after current-term replication, got node-1=%d other=%d",
			n1.CommitIndex, other.CommitIndex)
	}
}
