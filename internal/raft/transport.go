package raft

import "sync"

// Transport delivers Raft RPCs between nodes.
type Transport interface {
	SendRequestVote(from, to string, args RequestVoteArgs) (RequestVoteReply, bool)
	SendAppendEntries(from, to string, args AppendEntriesArgs) (AppendEntriesReply, bool)
}

type link struct {
	from string
	to   string
}

// LocalTransport is a synchronous in-memory Transport with partition/drop controls.
type LocalTransport struct {
	mu      sync.RWMutex
	nodes   map[string]*Node
	dropped map[link]bool
}

// NewLocalTransport constructs an empty LocalTransport.
func NewLocalTransport() *LocalTransport {
	return &LocalTransport{
		nodes:   make(map[string]*Node),
		dropped: make(map[link]bool),
	}
}

// Register adds a node to the transport routing table.
func (t *LocalTransport) Register(node *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[node.id] = node
}

// SetDrop enables or disables one-way packet drops from -> to.
func (t *LocalTransport) SetDrop(from, to string, drop bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if drop {
		t.dropped[link{from: from, to: to}] = true
	} else {
		delete(t.dropped, link{from: from, to: to})
	}
}

// Isolate drops all inbound and outbound RPCs for the given node ID.
func (t *LocalTransport) Isolate(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for peerID := range t.nodes {
		if peerID == id {
			continue
		}
		t.dropped[link{from: id, to: peerID}] = true
		t.dropped[link{from: peerID, to: id}] = true
	}
}

// Reconnect restores all inbound and outbound RPCs for the given node ID.
func (t *LocalTransport) Reconnect(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for peerID := range t.nodes {
		if peerID == id {
			continue
		}
		delete(t.dropped, link{from: id, to: peerID})
		delete(t.dropped, link{from: peerID, to: id})
	}
}

// HealAll clears all active link drops across the cluster.
func (t *LocalTransport) HealAll() {
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.dropped)
}

// SendRequestVote delivers a RequestVote RPC unless dropped or missing.
func (t *LocalTransport) SendRequestVote(from, to string, args RequestVoteArgs) (RequestVoteReply, bool) {
	t.mu.RLock()
	if t.dropped[link{from: from, to: to}] {
		t.mu.RUnlock()
		return RequestVoteReply{}, false
	}
	target := t.nodes[to]
	t.mu.RUnlock()

	if target == nil {
		return RequestVoteReply{}, false
	}
	return target.HandleRequestVote(args), true
}

// SendAppendEntries delivers an AppendEntries RPC with a copied Entries slice.
func (t *LocalTransport) SendAppendEntries(from, to string, args AppendEntriesArgs) (AppendEntriesReply, bool) {
	t.mu.RLock()
	if t.dropped[link{from: from, to: to}] {
		t.mu.RUnlock()
		return AppendEntriesReply{}, false
	}
	target := t.nodes[to]
	t.mu.RUnlock()

	if target == nil {
		return AppendEntriesReply{}, false
	}

	if len(args.Entries) > 0 {
		copied := make([]LogEntry, len(args.Entries))
		copy(copied, args.Entries)
		args.Entries = copied
	}
	return target.HandleAppendEntries(args), true
}
