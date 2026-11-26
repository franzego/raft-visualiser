package raft

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxEvents        = 50
	maxCommitHistory = 80
)

type ClusterConfig struct {
	NodeIDs                 []string
	HeartbeatInterval       int
	ElectionMin             int
	ElectionMax             int
	InitialElectionTimeouts map[string]int
	Seed                    int64
	OnSnapshot              func(ClusterSnapshot)
}

type Cluster struct {
	order     []string
	nodes     map[string]*Node
	transport *LocalTransport
	tick      atomic.Int64

	snapMu     sync.Mutex
	onSnapshot func(ClusterSnapshot)

	eventMu            sync.Mutex
	eventSeq           int64
	events             []ClusterEvent
	commitHistory      []CommitPoint
	termLeaders        map[int]string
	splitBrainDetected bool
}

func NewCluster(cfg ClusterConfig) *Cluster {
	ids := append([]string(nil), cfg.NodeIDs...)
	if len(ids) == 0 {
		ids = []string{"node-1", "node-2", "node-3"}
	}
	slices.Sort(ids)

	baseSeed := cfg.Seed
	if baseSeed == 0 {
		baseSeed = time.Now().UnixNano()
	}

	c := &Cluster{
		order:         ids,
		nodes:         make(map[string]*Node, len(ids)),
		events:        make([]ClusterEvent, 0, maxEvents),
		commitHistory: make([]CommitPoint, 0, maxCommitHistory),
		termLeaders:   make(map[int]string),
		onSnapshot:    cfg.OnSnapshot,
	}

	c.transport = NewLocalTransport(baseSeed+97, c.recordEvent)

	for i, id := range ids {
		peers := make([]string, 0, len(ids)-1)
		for _, other := range ids {
			if other != id {
				peers = append(peers, other)
			}
		}

		initialTimeout := 0
		if cfg.InitialElectionTimeouts != nil {
			initialTimeout = cfg.InitialElectionTimeouts[id]
		}

		node := NewNode(NodeConfig{
			ID:                     id,
			Peers:                  peers,
			HeartbeatInterval:      cfg.HeartbeatInterval,
			ElectionMin:            cfg.ElectionMin,
			ElectionMax:            cfg.ElectionMax,
			InitialElectionTimeout: initialTimeout,
			Rand:                   rand.New(rand.NewSource(baseSeed + int64(i+1)*7919)),
			Transport:              c.transport,
			OnEvent:                c.recordEvent,
		})
		c.nodes[id] = node
		c.transport.Register(node)
	}

	c.recordCommitPoint(0, true)
	return c
}

func (c *Cluster) SetOnSnapshot(fn func(ClusterSnapshot)) {
	c.snapMu.Lock()
	c.onSnapshot = fn
	c.snapMu.Unlock()
}

func (c *Cluster) recordEvent(kind, nodeID, peerID string, term int, detail string) {
	c.eventMu.Lock()
	c.eventSeq++
	ev := ClusterEvent{
		Seq:       c.eventSeq,
		Tick:      c.tick.Load(),
		Timestamp: time.Now().UTC(),
		Kind:      kind,
		NodeID:    nodeID,
		PeerID:    peerID,
		Term:      term,
		Detail:    detail,
	}
	c.events = append(c.events, ev)
	if len(c.events) > maxEvents {
		c.events = append([]ClusterEvent(nil), c.events[len(c.events)-maxEvents:]...)
	}

	if kind == "leader_elected" && term > 0 && nodeID != "" {
		if prev, ok := c.termLeaders[term]; ok && prev != nodeID {
			c.splitBrainDetected = true
		} else {
			c.termLeaders[term] = nodeID
		}
	}
	c.eventMu.Unlock()
}

func (c *Cluster) Tick() {
	t := c.tick.Add(1)
	c.transport.SetTick(t)
	for _, id := range c.order {
		c.nodes[id].Tick()
	}
	c.transport.DeliverDue(t)
	c.recordCommitPoint(t, false)
	c.emitSnapshot()
}

func (c *Cluster) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.Tick()
		}
	}
}

func (c *Cluster) SubmitCommand(command string) (LogEntry, string, error) {
	leader := c.currentLeader()
	if leader == nil {
		return LogEntry{}, "", ErrNoLeader
	}

	entry, err := leader.Propose(command)
	if err != nil {
		return LogEntry{}, "", err
	}

	leader.Replicate()
	t := c.tick.Load()
	c.transport.DeliverDue(t)
	c.recordCommitPoint(t, true)
	c.emitSnapshot()
	return entry, leader.id, nil
}

func (c *Cluster) CurrentLeaderID() string {
	if leader := c.currentLeader(); leader != nil {
		return leader.id
	}
	return ""
}

func (c *Cluster) resolveTargetID(id string) (string, error) {
	if id == "leader" {
		leader := c.currentLeader()
		if leader == nil {
			return "", ErrNoLeader
		}
		return leader.id, nil
	}
	if _, ok := c.nodes[id]; !ok {
		return "", fmt.Errorf("%w: %s", ErrNodeNotFound, id)
	}
	return id, nil
}

func (c *Cluster) KillNode(id string) (string, error) {
	targetID, err := c.resolveTargetID(id)
	if err != nil {
		return "", err
	}
	c.nodes[targetID].Kill()
	c.transport.DropQueuedForNode(targetID)
	c.recordEvent("node_killed", targetID, "", 0, fmt.Sprintf("%s killed", targetID))
	c.recordCommitPoint(c.tick.Load(), true)
	c.emitSnapshot()
	return targetID, nil
}

func (c *Cluster) PauseNode(id string) (string, error) {
	targetID, err := c.resolveTargetID(id)
	if err != nil {
		return "", err
	}
	c.nodes[targetID].Pause()
	c.recordEvent("node_paused", targetID, "", 0, fmt.Sprintf("%s paused", targetID))
	c.emitSnapshot()
	return targetID, nil
}

func (c *Cluster) RestartNode(id string) (string, error) {
	targetID, err := c.resolveTargetID(id)
	if err != nil {
		return "", err
	}
	c.nodes[targetID].Restart()
	c.recordEvent("node_restarted", targetID, "", 0, fmt.Sprintf("%s restarted", targetID))
	c.recordCommitPoint(c.tick.Load(), true)
	c.emitSnapshot()
	return targetID, nil
}

func (c *Cluster) IsolateNode(id string) (string, error) {
	targetID, err := c.resolveTargetID(id)
	if err != nil {
		return "", err
	}
	c.transport.Isolate(targetID)
	c.recordEvent("partition_changed", targetID, "", 0, fmt.Sprintf("%s isolated", targetID))
	c.emitSnapshot()
	return targetID, nil
}

func (c *Cluster) ReconnectNode(id string) error {
	targetID, err := c.resolveTargetID(id)
	if err != nil {
		return err
	}
	c.transport.Reconnect(targetID)
	c.recordEvent("partition_changed", targetID, "", 0, fmt.Sprintf("%s reconnected", targetID))
	c.emitSnapshot()
	return nil
}

func (c *Cluster) PartitionGroups(groups [][]string) error {
	for _, g := range groups {
		for _, id := range g {
			if _, ok := c.nodes[id]; !ok {
				return fmt.Errorf("%w: %s", ErrNodeNotFound, id)
			}
		}
	}
	c.transport.PartitionGroups(groups)
	c.recordEvent("partition_changed", "", "", 0, fmt.Sprintf("symmetric partition %v", groups))
	c.emitSnapshot()
	return nil
}

func (c *Cluster) SetLinkDrop(from, to string, drop, symmetric bool) error {
	if _, ok := c.nodes[from]; !ok {
		return fmt.Errorf("%w: %s", ErrNodeNotFound, from)
	}
	if _, ok := c.nodes[to]; !ok {
		return fmt.Errorf("%w: %s", ErrNodeNotFound, to)
	}
	if symmetric {
		c.transport.SetSymmetricDrop(from, to, drop)
	} else {
		c.transport.SetDrop(from, to, drop)
	}
	action := "restored"
	if drop {
		action = "dropped"
	}
	arrow := "->"
	if symmetric {
		arrow = "<->"
	}
	c.recordEvent("partition_changed", from, to, 0, fmt.Sprintf("link %s %s %s %s", from, arrow, to, action))
	c.emitSnapshot()
	return nil
}

func (c *Cluster) SetNetworkFaults(dropProb, delayProb float64, maxDelayTicks int) {
	c.transport.SetNetworkFaults(dropProb, delayProb, maxDelayTicks)
	state := c.transport.State()
	c.recordEvent("network_faults_changed", "", "", 0,
		fmt.Sprintf("drop=%.0f%% delay=%.0f%% maxDelay=%dt", state.DropProb*100, state.DelayProb*100, state.MaxDelayTicks))
	c.emitSnapshot()
}

func (c *Cluster) HealPartitions() {
	c.transport.HealPartitions()
	c.recordEvent("partition_changed", "", "", 0, "all partitions cleared")
	c.emitSnapshot()
}

func (c *Cluster) HealAll() {
	c.transport.HealAll()
	for _, id := range c.order {
		c.nodes[id].Restart()
	}
	c.recordEvent("chaos_healed", "", "", 0, "all partitions cleared and nodes alive")
	c.recordCommitPoint(c.tick.Load(), true)
	c.emitSnapshot()
}

func (c *Cluster) currentLeader() *Node {
	var best *Node
	bestTerm := -1
	for _, id := range c.order {
		snap := c.nodes[id].Snapshot()
		if snap.Status == StatusAlive && snap.Role == Leader && snap.Term > bestTerm {
			best = c.nodes[id]
			bestTerm = snap.Term
		}
	}
	return best
}

func (c *Cluster) recordCommitPoint(tick int64, force bool) {
	commits := make(map[string]int, len(c.order))
	leaderID := ""
	leaderTerm := 0
	leaderCommit := 0
	bestTerm := -1

	for _, id := range c.order {
		snap := c.nodes[id].Snapshot()
		commits[id] = snap.CommitIndex
		if snap.Status == StatusAlive && snap.Role == Leader && snap.Term > bestTerm {
			leaderID = snap.ID
			leaderTerm = snap.Term
			leaderCommit = snap.CommitIndex
			bestTerm = snap.Term
		}
	}

	c.eventMu.Lock()
	defer c.eventMu.Unlock()

	shouldRecord := force || len(c.commitHistory) == 0
	if !shouldRecord {
		last := c.commitHistory[len(c.commitHistory)-1]
		if tick-last.Tick >= 5 || last.LeaderID != leaderID {
			shouldRecord = true
		} else {
			for id, ci := range commits {
				if last.Commits[id] != ci {
					shouldRecord = true
					break
				}
			}
		}
	}
	if !shouldRecord {
		return
	}

	point := CommitPoint{
		Tick:         tick,
		Term:         leaderTerm,
		LeaderID:     leaderID,
		LeaderCommit: leaderCommit,
		Commits:      commits,
	}
	c.commitHistory = append(c.commitHistory, point)
	if len(c.commitHistory) > maxCommitHistory {
		c.commitHistory = append([]CommitPoint(nil), c.commitHistory[len(c.commitHistory)-maxCommitHistory:]...)
	}
}

func (c *Cluster) Snapshot() ClusterSnapshot {
	nodes := make([]NodeSnapshot, 0, len(c.order))
	leaderID := ""
	leaderCommit := 0
	bestTerm := -1
	maxLogLen := 0
	maxCommit := 0

	termLeaders := make(map[int]int)
	for _, id := range c.order {
		snap := c.nodes[id].Snapshot()
		if len(snap.Log) > maxLogLen {
			maxLogLen = len(snap.Log)
		}
		if snap.CommitIndex > maxCommit {
			maxCommit = snap.CommitIndex
		}
		if snap.Status == StatusAlive && snap.Role == Leader {
			termLeaders[snap.Term]++
			if snap.Term > bestTerm {
				leaderID = snap.ID
				leaderCommit = snap.CommitIndex
				bestTerm = snap.Term
			}
		}
		nodes = append(nodes, snap)
	}

	targetCommit := leaderCommit
	if leaderID == "" {
		targetCommit = maxCommit
	}
	for i := range nodes {
		if nodes[i].Status == StatusDead {
			nodes[i].ReplicationLag = maxLogLen
			nodes[i].CommitLag = targetCommit
		} else {
			if maxLogLen > len(nodes[i].Log) {
				nodes[i].ReplicationLag = maxLogLen - len(nodes[i].Log)
			}
			if targetCommit > nodes[i].CommitIndex {
				nodes[i].CommitLag = targetCommit - nodes[i].CommitIndex
			}
		}
	}

	c.eventMu.Lock()
	for _, count := range termLeaders {
		if count > 1 {
			c.splitBrainDetected = true
		}
	}
	splitBrain := c.splitBrainDetected
	events := make([]ClusterEvent, len(c.events))
	copy(events, c.events)
	history := make([]CommitPoint, len(c.commitHistory))
	for i, pt := range c.commitHistory {
		commitsCopy := make(map[string]int, len(pt.Commits))
		for k, v := range pt.Commits {
			commitsCopy[k] = v
		}
		pt.Commits = commitsCopy
		history[i] = pt
	}
	c.eventMu.Unlock()

	return ClusterSnapshot{
		Tick:               c.tick.Load(),
		LeaderID:           leaderID,
		Timestamp:          time.Now().UTC(),
		SplitBrainDetected: splitBrain,
		Nodes:              nodes,
		Chaos:              c.transport.State(),
		Events:             events,
		CommitHistory:      history,
	}
}

func (c *Cluster) emitSnapshot() {
	c.snapMu.Lock()
	fn := c.onSnapshot
	c.snapMu.Unlock()
	if fn != nil {
		fn(c.Snapshot())
	}
}

func (c *Cluster) Transport() *LocalTransport {
	return c.transport
}

func (c *Cluster) Node(id string) *Node {
	return c.nodes[id]
}
