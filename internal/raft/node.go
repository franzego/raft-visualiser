package raft

import (
	"math/rand"
	"slices"
	"strings"
	"sync"
)

// NodeConfig configures a single Raft node.
type NodeConfig struct {
	ID                     string
	Peers                  []string
	HeartbeatInterval      int
	minRandVal             int
	maxRandVal             int
	InitialElectionTimeout int
	Rand                   *rand.Rand
	Transport              Transport
}

// Node implements a single Raft consensus state machineof the Raft paper.
type Node struct {
	mu sync.Mutex

	id        string
	peers     []string
	transport Transport

	heartbeatInterval int
	minRandVal        int
	maxRandVal        int
	rnd               *rand.Rand

	// Persistent state on all servers
	currentTerm int
	votedFor    string
	log         []LogEntry // log[0] is a sentinel {Index: 0, Term: 0}

	// Volatile state on all servers.
	commitIndex int
	lastApplied int
	role        Role
	leaderID    string

	// Volatile state on leaders.
	nextIndex  map[string]int
	matchIndex map[string]int

	// Tick-based timers.
	toStartElectionTicker int
	electionTimeout       int
	heartbeatElapsed      int
}

// NewNode creates a Follower node
func NewNode(cfg NodeConfig) *Node {
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = 3 // 3 ticks
	}
	emin := cfg.minRandVal
	if emin <= 0 {
		emin = 10
	}
	emax := cfg.maxRandVal
	if emax < emin {
		emax = emin
	}
	rnd := cfg.Rand
	if rnd == nil {
		rnd = rand.New(rand.NewSource(1))
	}
	peers := append([]string(nil), cfg.Peers...)
	slices.Sort(peers)

	n := &Node{
		id:                cfg.ID,
		peers:             peers,
		transport:         cfg.Transport,
		heartbeatInterval: hb,
		minRandVal:        emin,
		maxRandVal:        emax,
		rnd:               rnd,
		log:               []LogEntry{{Index: 0, Term: 0}},
		role:              Follower,
	}
	if cfg.InitialElectionTimeout > 0 {
		n.electionTimeout = cfg.InitialElectionTimeout
	} else {
		n.resetElectionTimeoutLocked()
	}
	return n
}

func (n *Node) resetElectionTimeoutLocked() {
	span := n.maxRandVal - n.minRandVal + 1
	if span <= 1 {
		n.electionTimeout = n.minRandVal
		return
	}
	n.electionTimeout = n.minRandVal + n.rnd.Intn(span)
}

// stepDownLocked is called when a follower receives an rpc of a term superior to its current term. It takes that term and also becomes a follower if it was a candidate when the RPC arrived.
func (n *Node) stepDownLocked(newTerm int) {
	n.currentTerm = newTerm
	n.role = Follower
	n.votedFor = ""
	n.leaderID = ""
	n.toStartElectionTicker = 0
	n.resetElectionTimeoutLocked()
}

func (n *Node) applyCommittedLocked() {
	if n.lastApplied < n.commitIndex {
		n.lastApplied = n.commitIndex
	}
}

// Tick advances the node's logical clock by one tick (A tick is 50ms). 3 ticks represents the heartbeat the leader uses to keep in touch with the rest of the cluster(the heartbeatInterval). If the followers don't get a heartbeat in 3 ticks(toStartElectionTicker), the node with the shortest time (electionTimeout), positions itself as the leader - It increases its term, moves to candidate role and send RPC vote message.
func (n *Node) Tick() {
	n.mu.Lock()
	if n.role == Leader {
		n.heartbeatElapsed++
		ok := n.heartbeatElapsed >= n.heartbeatInterval
		if ok {
			n.heartbeatElapsed = 0
		}
		n.mu.Unlock()
		if ok {
			n.broadcastAppendEntries()
		}
		return
	}

	n.toStartElectionTicker++
	shouldElect := n.toStartElectionTicker >= n.electionTimeout
	n.mu.Unlock()

	if shouldElect {
		n.startElection()
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.leaderID = ""
	n.toStartElectionTicker = 0
	n.resetElectionTimeoutLocked()

	term := n.currentTerm
	lastIdx := len(n.log) - 1
	lastTerm := n.log[lastIdx].Term
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	votes := 1
	majority := (len(peers)+1)/2 + 1
	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: lastIdx,
		LastLogTerm:  lastTerm,
	}

	if votes >= majority {
		n.mu.Lock()
		if n.role == Candidate && n.currentTerm == term {
			n.becomeLeaderLocked()
		}
		n.mu.Unlock()
		return
	}

	for _, peer := range peers {
		if n.transport == nil {
			break
		}
		reply, ok := n.transport.SendRequestVote(n.id, peer, args)
		if !ok {
			continue
		}

		n.mu.Lock()
		if reply.Term > n.currentTerm {
			n.stepDownLocked(reply.Term)
			n.mu.Unlock()
			return
		}
		if n.role != Candidate || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		if reply.VoteGranted {
			votes++
			if votes >= majority {
				n.becomeLeaderLocked()
				n.mu.Unlock()
				// Immediately assert leadership and replicate logs via empty/pending AppendEntries.
				n.broadcastAppendEntries()
				return
			}
		}
		n.mu.Unlock()
	}
}

func (n *Node) becomeLeaderLocked() {
	n.role = Leader
	n.leaderID = n.id
	n.heartbeatElapsed = 0
	n.nextIndex = make(map[string]int, len(n.peers))
	n.matchIndex = make(map[string]int, len(n.peers))
	nextIdx := len(n.log)
	for _, peer := range n.peers {
		n.nextIndex[peer] = nextIdx
		n.matchIndex[peer] = 0
	}
}

// Replicate triggers an immediate AppendEntries round if this node is currently Leader.
func (n *Node) Replicate() {
	n.mu.Lock()
	isLeader := n.role == Leader
	n.mu.Unlock()
	if isLeader {
		n.broadcastAppendEntries()
	}
}

func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	peers := append([]string(nil), n.peers...)
	n.mu.Unlock()

	for _, peer := range peers {
		n.sendAppendEntriesToPeer(peer)
	}
}

func (n *Node) sendAppendEntriesToPeer(peer string) {
	if n.transport == nil {
		return
	}

	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	nextIdx := n.nextIndex[peer]
	if nextIdx < 1 {
		nextIdx = 1
	}
	if nextIdx > len(n.log) {
		nextIdx = len(n.log)
	}
	prevLogIndex := nextIdx - 1
	prevLogTerm := n.log[prevLogIndex].Term

	var entries []LogEntry
	if nextIdx < len(n.log) {
		entries = make([]LogEntry, len(n.log)-nextIdx)
		copy(entries, n.log[nextIdx:])
	}

	args := AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	reply, ok := n.transport.SendAppendEntries(n.id, peer, args)
	if !ok {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term) // we stop being the leader, as someone else has now taken over.
		return
	}
	if n.role != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > n.matchIndex[peer] {
			n.matchIndex[peer] = newMatch
		}
		if newMatch+1 > n.nextIndex[peer] {
			n.nextIndex[peer] = newMatch + 1
		}
		n.advanceCommitIndexLocked()
	} else {
		if n.nextIndex[peer] > 1 {
			n.nextIndex[peer]--
		}
	}
}

// advanceCommitIndexLocked only entries from the leader's currentTerm are committed by counting replicas.
func (n *Node) advanceCommitIndexLocked() {
	majority := (len(n.peers)+1)/2 + 1
	for idx := len(n.log) - 1; idx > n.commitIndex; idx-- {
		if n.log[idx].Term != n.currentTerm {
			continue
		}
		replicated := 1
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= idx {
				replicated++
			}
		}
		if replicated >= majority {
			n.commitIndex = idx
			n.applyCommittedLocked()
			return
		}
	}
}

// HandleRequestVote processes an incoming RequestVote RPC
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
	}

	lastIdx := len(n.log) - 1
	lastTerm := n.log[lastIdx].Term
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		n.toStartElectionTicker = 0
		n.resetElectionTimeoutLocked()
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}

	return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}

// HandleAppendEntries processes an incoming AppendEntries RPC
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
	} else if n.role != Follower {
		n.role = Follower
	}

	n.leaderID = args.LeaderID
	n.toStartElectionTicker = 0
	n.resetElectionTimeoutLocked()

	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(n.log) || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(n.log) {
			if n.log[idx].Term != entry.Term {
				n.log = n.log[:idx]
				n.log = append(n.log, args.Entries[i:]...)
				break
			}
		} else {
			n.log = append(n.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > n.commitIndex {
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		newCommit := args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if len(n.log)-1 < newCommit {
			newCommit = len(n.log) - 1
		}
		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			n.applyCommittedLocked()
		}
	}

	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// Propose appends a command to the leader's local log.
func (n *Node) Propose(command string) (LogEntry, error) {
	if strings.TrimSpace(command) == "" {
		return LogEntry{}, ErrEmptyCommand
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return LogEntry{}, ErrNotLeader
	}

	entry := LogEntry{
		Index:   len(n.log),
		Term:    n.currentTerm,
		Command: command,
	}
	n.log = append(n.log, entry)
	return entry, nil
}

// Snapshot returns a thread-safe copy of the node's observable state.
func (n *Node) Snapshot() NodeSnapshot {
	n.mu.Lock()
	defer n.mu.Unlock()

	entries := make([]LogEntry, len(n.log)-1)
	copy(entries, n.log[1:])

	return NodeSnapshot{
		ID:          n.id,
		Role:        n.role,
		Term:        n.currentTerm,
		VotedFor:    n.votedFor,
		LeaderID:    n.leaderID,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		Log:         entries,
	}
}
