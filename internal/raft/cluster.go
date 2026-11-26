package raft

import (
	"context"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// ClusterConfig configures a Raft cluster.
type ClusterConfig struct {
	NodeIDs                 []string
	HeartbeatInterval       int
	ElectionMin             int
	ElectionMax             int
	InitialElectionTimeouts map[string]int
	Seed                    int64
	OnSnapshot              func(ClusterSnapshot)
}

// Cluster coordinates a set of Raft nodes over an in-memory LocalTransport.
type Cluster struct {
	order     []string
	nodes     map[string]*Node
	transport *LocalTransport
	tick      atomic.Int64

	mu         sync.Mutex
	onSnapshot func(ClusterSnapshot)
}

// NewCluster creates a 3-node (by default) Raft cluster.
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

	transport := NewLocalTransport()
	nodes := make(map[string]*Node, len(ids))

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
			minRandVal:             cfg.ElectionMin,
			maxRandVal:             cfg.ElectionMax,
			InitialElectionTimeout: initialTimeout,
			Rand:                   rand.New(rand.NewSource(baseSeed + int64(i+1)*7919)),
			Transport:              transport,
		})
		nodes[id] = node
		transport.Register(node)
	}

	return &Cluster{
		order:      ids,
		nodes:      nodes,
		transport:  transport,
		onSnapshot: cfg.OnSnapshot,
	}
}

// SetOnSnapshot updates the snapshot listener callback.
func (c *Cluster) SetOnSnapshot(fn func(ClusterSnapshot)) {
	c.mu.Lock()
	c.onSnapshot = fn
	c.mu.Unlock()
}

// Tick advances every node in deterministic ID order and emits a cluster snapshot.
func (c *Cluster) Tick() {
	for _, id := range c.order {
		c.nodes[id].Tick()
	}
	c.tick.Add(1)
	c.emitSnapshot()
}

// Run ticks the cluster at the given interval until ctx is cancelled.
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

// SubmitCommand appends a command to the current leader and triggers immediate replication.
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
	c.emitSnapshot()
	return entry, leader.id, nil
}

func (c *Cluster) currentLeader() *Node {
	var best *Node
	bestTerm := -1
	for _, id := range c.order {
		snap := c.nodes[id].Snapshot()
		if snap.Role == Leader && snap.Term > bestTerm {
			best = c.nodes[id]
			bestTerm = snap.Term
		}
	}
	return best
}

// Snapshot returns a consistent snapshot of all nodes in sorted ID order.
func (c *Cluster) Snapshot() ClusterSnapshot {
	nodes := make([]NodeSnapshot, 0, len(c.order))
	leaderID := ""
	bestTerm := -1

	for _, id := range c.order {
		snap := c.nodes[id].Snapshot()
		if snap.Role == Leader && snap.Term > bestTerm {
			leaderID = snap.ID
			bestTerm = snap.Term
		}
		nodes = append(nodes, snap)
	}

	return ClusterSnapshot{
		Tick:      c.tick.Load(),
		LeaderID:  leaderID,
		Timestamp: time.Now().UTC(),
		Nodes:     nodes,
	}
}

func (c *Cluster) emitSnapshot() {
	c.mu.Lock()
	fn := c.onSnapshot
	c.mu.Unlock()
	if fn != nil {
		fn(c.Snapshot())
	}
}

// Transport returns the cluster's LocalTransport for testing or chaos injection.
func (c *Cluster) Transport() *LocalTransport {
	return c.transport
}

// Node returns the Node for a given ID, or nil if not found.
func (c *Cluster) Node(id string) *Node {
	return c.nodes[id]
}
