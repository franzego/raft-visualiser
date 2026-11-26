package raft

import "testing"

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

	tickCluster(c, 6)
	snap := c.Snapshot()
	for _, n := range snap.Nodes {
		if n.CommitIndex != 2 || n.LastApplied != 2 {
			t.Fatalf("node %s expected commitIndex=2, lastApplied=2; got commit=%d applied=%d", n.ID, n.CommitIndex, n.LastApplied)
		}
		assertLogsEqual(t, snap.Nodes[0].Log, n.Log)
	}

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

	c.Transport().Isolate("node-1")
	if _, err := c.Node("node-1").Propose("stale-uncommitted"); err != nil {
		t.Fatalf("Propose on isolated node-1 failed: %v", err)
	}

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
	c := newDeterministicCluster()
	tickCluster(c, 4)

	c.Transport().Isolate("node-1")
	if _, err := c.Node("node-1").Propose("term1-entry"); err != nil {
		t.Fatalf("Propose on node-1 failed: %v", err)
	}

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

	c.Transport().HealAll()
	c.Transport().Isolate(term2LeaderID)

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

	tickCluster(c, 8)
	n1 := c.Node("node-1").Snapshot()
	other := c.Node(otherID).Snapshot()
	if n1.CommitIndex != 0 || other.CommitIndex != 0 {
		t.Fatalf("Section 5.4.2 violated: old-term entry committed without current-term entry (node-1 commit=%d, other commit=%d)",
			n1.CommitIndex, other.CommitIndex)
	}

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

func TestNodeKillRestartPreservesPersistentAndConverges(t *testing.T) {
	c := newDeterministicCluster()
	tickCluster(c, 4)

	if _, _, err := c.SubmitCommand("write-1"); err != nil {
		t.Fatalf("SubmitCommand write-1 failed: %v", err)
	}
	tickCluster(c, 6)

	killedID, err := c.KillNode("leader")
	if err != nil {
		t.Fatalf("KillNode(leader) failed: %v", err)
	}
	if killedID != "node-1" {
		t.Fatalf("expected node-1 to be killed, got %q", killedID)
	}
	if snap := c.Node("node-1").Snapshot(); snap.Status != StatusDead || snap.CommitIndex != 0 || len(snap.Log) != 1 {
		t.Fatalf("expected dead node-1 to keep persistent log len=1 and reset volatile commitIndex=0, got %+v", snap)
	}

	newLeader := ""
	for range 40 {
		c.Tick()
		if id := c.CurrentLeaderID(); id != "" && id != "node-1" {
			newLeader = id
			break
		}
	}
	if newLeader == "" {
		t.Fatalf("expected surviving nodes to elect a new leader")
	}

	if _, _, err := c.SubmitCommand("write-2"); err != nil {
		t.Fatalf("SubmitCommand write-2 failed: %v", err)
	}
	tickCluster(c, 6)

	if _, err := c.RestartNode("node-1"); err != nil {
		t.Fatalf("RestartNode failed: %v", err)
	}
	tickCluster(c, 10)

	want := []LogEntry{
		{Index: 1, Term: 1, Command: "write-1"},
		{Index: 2, Term: 2, Command: "write-2"},
	}
	snap := c.Snapshot()
	if snap.SplitBrainDetected {
		t.Fatalf("unexpected split-brain detected")
	}
	for _, n := range snap.Nodes {
		if n.Status != StatusAlive {
			t.Fatalf("expected %s alive, got %s", n.ID, n.Status)
		}
		if n.CommitIndex != 2 || n.ReplicationLag != 0 || n.CommitLag != 0 {
			t.Fatalf("expected %s converged at commitIndex=2 with zero lag, got %+v", n.ID, n)
		}
		assertLogsEqual(t, want, n.Log)
	}
}

func TestNodePauseAndResumeStepDown(t *testing.T) {
	c := newDeterministicCluster()
	tickCluster(c, 4)

	if _, err := c.PauseNode("node-1"); err != nil {
		t.Fatalf("PauseNode failed: %v", err)
	}
	if snap := c.Node("node-1").Snapshot(); snap.Status != StatusPaused {
		t.Fatalf("expected node-1 Paused, got %s", snap.Status)
	}

	newLeader := ""
	for range 40 {
		c.Tick()
		if id := c.CurrentLeaderID(); id != "" && id != "node-1" {
			newLeader = id
			break
		}
	}
	if newLeader == "" {
		t.Fatalf("expected Term 2 leader while node-1 is paused")
	}

	if _, _, err := c.SubmitCommand("during-pause"); err != nil {
		t.Fatalf("SubmitCommand failed: %v", err)
	}
	tickCluster(c, 6)

	if _, err := c.RestartNode("node-1"); err != nil {
		t.Fatalf("RestartNode on paused node failed: %v", err)
	}
	tickCluster(c, 8)

	n1 := c.Node("node-1").Snapshot()
	if n1.Status != StatusAlive || n1.Role != Follower || n1.Term < 2 || n1.CommitIndex != 1 {
		t.Fatalf("expected resumed node-1 to step down and catch up, got %+v", n1)
	}
}

func TestAsymmetricPartition(t *testing.T) {
	c := newDeterministicCluster()
	tickCluster(c, 4)

	if _, _, err := c.SubmitCommand("before-asym"); err != nil {
		t.Fatalf("SubmitCommand failed: %v", err)
	}
	tickCluster(c, 6)

	// Cut only node-1 -> node-3; node-3 -> node-1 remains open.
	if err := c.SetLinkDrop("node-1", "node-3", true, false); err != nil {
		t.Fatalf("SetLinkDrop failed: %v", err)
	}
	if _, _, err := c.SubmitCommand("asym-entry"); err != nil {
		t.Fatalf("SubmitCommand failed: %v", err)
	}
	tickCluster(c, 6)

	n2 := c.Node("node-2").Snapshot()
	n3 := c.Node("node-3").Snapshot()
	if n2.CommitIndex != 2 {
		t.Fatalf("expected node-2 to commit index 2, got %d", n2.CommitIndex)
	}
	if len(n3.Log) != 1 || n3.CommitIndex != 1 {
		t.Fatalf("expected node-3 to lag behind asymmetric cut, got len=%d commit=%d", len(n3.Log), n3.CommitIndex)
	}

	if err := c.SetLinkDrop("node-1", "node-3", false, false); err != nil {
		t.Fatalf("SetLinkDrop restore failed: %v", err)
	}
	tickCluster(c, 8)

	n3 = c.Node("node-3").Snapshot()
	if n3.CommitIndex != 2 || len(n3.Log) != 2 {
		t.Fatalf("expected node-3 to converge after asymmetric link restored, got len=%d commit=%d", len(n3.Log), n3.CommitIndex)
	}
}

func TestPacketDropAndDelayProbabilities(t *testing.T) {
	c := newDeterministicCluster()
	tickCluster(c, 4)

	c.SetNetworkFaults(0.25, 0.5, 3)

	// Verify in-flight RPCs can be observed while delayed packets are queued.
	_, _, err := c.SubmitCommand("noisy-1")
	if err != nil {
		t.Fatalf("SubmitCommand noisy-1 failed: %v", err)
	}
	_, _, err = c.SubmitCommand("noisy-2")
	if err != nil {
		t.Fatalf("SubmitCommand noisy-2 failed: %v", err)
	}

	tickCluster(c, 60)

	// Clear faults and allow full convergence.
	c.SetNetworkFaults(0, 0, 0)
	tickCluster(c, 20)

	snap := c.Snapshot()
	if snap.SplitBrainDetected {
		t.Fatalf("split-brain detected under noisy network")
	}
	if snap.LeaderID == "" {
		t.Fatalf("expected an elected leader after faults cleared")
	}
	for _, n := range snap.Nodes {
		if n.CommitIndex != 2 || len(n.Log) != 2 {
			t.Fatalf("expected node %s to converge to 2 committed entries, got len=%d commit=%d", n.ID, len(n.Log), n.CommitIndex)
		}
	}
}

func TestStructuredEventsAndNoSplitBrain(t *testing.T) {
	c := newDeterministicCluster()
	tickCluster(c, 4)

	if _, _, err := c.SubmitCommand("ev-cmd"); err != nil {
		t.Fatalf("SubmitCommand failed: %v", err)
	}
	tickCluster(c, 6)

	if err := c.PartitionGroups([][]string{{"node-1"}, {"node-2", "node-3"}}); err != nil {
		t.Fatalf("PartitionGroups failed: %v", err)
	}
	tickCluster(c, 25)
	c.HealAll()
	tickCluster(c, 10)

	snap := c.Snapshot()
	if snap.SplitBrainDetected {
		t.Fatalf("expected SplitBrainDetected=false")
	}
	if len(snap.Events) == 0 {
		t.Fatalf("expected non-empty structured events")
	}
	if len(snap.CommitHistory) == 0 {
		t.Fatalf("expected non-empty commit history")
	}

	kinds := make(map[string]bool)
	var prevSeq int64
	for _, ev := range snap.Events {
		if ev.Seq <= prevSeq {
			t.Fatalf("event seq not strictly increasing: %d <= %d", ev.Seq, prevSeq)
		}
		prevSeq = ev.Seq
		kinds[ev.Kind] = true
	}
	for _, wantKind := range []string{"election_started", "leader_elected", "log_appended", "commit_advanced", "partition_changed", "chaos_healed"} {
		if !kinds[wantKind] {
			t.Fatalf("expected event kind %q in %v", wantKind, kinds)
		}
	}
}
