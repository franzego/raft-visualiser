package raft

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
)

type NodeConfig struct {
	ID                     string
	Peers                  []string
	HeartbeatInterval      int
	ElectionMin            int
	ElectionMax            int
	InitialElectionTimeout int
	Rand                   *rand.Rand
	Transport              Transport
	OnEvent                EventSink
}

type Node struct {
	mu sync.Mutex

	id        string
	peers     []string
	transport Transport
	onEvent   EventSink

	heartbeatInterval int
	electionMin       int
	electionMax       int
	rng               *rand.Rand

	status      NodeStatus
	currentTerm int
	votedFor    string
	log         []LogEntry

	commitIndex int
	lastApplied int
	role        Role
	leaderID    string

	nextIndex    map[string]int
	matchIndex   map[string]int
	votesGranted map[string]bool

	electionElapsed  int
	electionTimeout  int
	heartbeatElapsed int
}

func NewNode(cfg NodeConfig) *Node {
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = 3
	}
	emin := cfg.ElectionMin
	if emin <= 0 {
		emin = 10
	}
	emax := cfg.ElectionMax
	if emax < emin {
		emax = emin
	}
	rng := cfg.Rand
	if rng == nil {
		rng = rand.New(rand.NewSource(1))
	}
	peers := append([]string(nil), cfg.Peers...)
	slices.Sort(peers)

	n := &Node{
		id:                cfg.ID,
		peers:             peers,
		transport:         cfg.Transport,
		onEvent:           cfg.OnEvent,
		heartbeatInterval: hb,
		electionMin:       emin,
		electionMax:       emax,
		rng:               rng,
		status:            StatusAlive,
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

func (n *Node) emit(kind, peerID string, term int, detail string) {
	if n.onEvent != nil {
		n.onEvent(kind, n.id, peerID, term, detail)
	}
}

func (n *Node) Status() NodeStatus {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.status
}

func (n *Node) Pause() {
	n.mu.Lock()
	if n.status == StatusAlive {
		n.status = StatusPaused
	}
	n.mu.Unlock()
}

func (n *Node) Kill() {
	n.mu.Lock()
	n.status = StatusDead
	n.role = Follower
	n.leaderID = ""
	n.commitIndex = 0
	n.lastApplied = 0
	n.nextIndex = nil
	n.matchIndex = nil
	n.votesGranted = nil
	n.electionElapsed = 0
	n.heartbeatElapsed = 0
	n.mu.Unlock()
}

func (n *Node) Restart() {
	n.mu.Lock()
	wasDead := n.status == StatusDead
	if wasDead {
		n.role = Follower
		n.leaderID = ""
		n.commitIndex = 0
		n.lastApplied = 0
		n.nextIndex = nil
		n.matchIndex = nil
		n.votesGranted = nil
		n.electionElapsed = 0
		n.heartbeatElapsed = 0
		n.resetElectionTimeoutLocked()
	}
	n.status = StatusAlive
	n.mu.Unlock()
}

func (n *Node) resetElectionTimeoutLocked() {
	span := n.electionMax - n.electionMin + 1
	if span <= 1 {
		n.electionTimeout = n.electionMin
		return
	}
	n.electionTimeout = n.electionMin + n.rng.Intn(span)
}

func (n *Node) stepDownLocked(newTerm int) {
	n.currentTerm = newTerm
	n.role = Follower
	n.votedFor = ""
	n.leaderID = ""
	n.votesGranted = nil
	n.electionElapsed = 0
	n.resetElectionTimeoutLocked()
}

func (n *Node) applyCommittedLocked() {
	if n.lastApplied < n.commitIndex {
		n.lastApplied = n.commitIndex
	}
}

func (n *Node) Tick() {
	n.mu.Lock()
	if n.status != StatusAlive {
		n.mu.Unlock()
		return
	}
	if n.role == Leader {
		n.heartbeatElapsed++
		shouldBroadcast := n.heartbeatElapsed >= n.heartbeatInterval
		if shouldBroadcast {
			n.heartbeatElapsed = 0
		}
		n.mu.Unlock()
		if shouldBroadcast {
			n.broadcastAppendEntries()
		}
		return
	}

	n.electionElapsed++
	shouldElect := n.electionElapsed >= n.electionTimeout
	n.mu.Unlock()

	if shouldElect {
		n.startElection()
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.status != StatusAlive {
		n.mu.Unlock()
		return
	}
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id
	n.leaderID = ""
	n.votesGranted = map[string]bool{n.id: true}
	n.electionElapsed = 0
	n.resetElectionTimeoutLocked()

	term := n.currentTerm
	lastIdx := len(n.log) - 1
	lastTerm := n.log[lastIdx].Term
	peers := append([]string(nil), n.peers...)
	majority := (len(peers)+1)/2 + 1
	if len(n.votesGranted) >= majority {
		n.becomeLeaderLocked()
		n.mu.Unlock()
		n.emit("election_started", "", term, fmt.Sprintf("started election in term %d", term))
		n.emit("leader_elected", "", term, fmt.Sprintf("elected leader in term %d", term))
		return
	}
	n.mu.Unlock()

	n.emit("election_started", "", term, fmt.Sprintf("started election in term %d", term))

	if n.transport == nil {
		return
	}

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: lastIdx,
		LastLogTerm:  lastTerm,
	}
	for _, peer := range peers {
		n.transport.SendRequestVote(n.id, peer, args)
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

func (n *Node) Replicate() {
	n.mu.Lock()
	isLeader := n.status == StatusAlive && n.role == Leader
	n.mu.Unlock()
	if isLeader {
		n.broadcastAppendEntries()
	}
}

func (n *Node) broadcastAppendEntries() {
	if n.transport == nil {
		return
	}

	n.mu.Lock()
	if n.status != StatusAlive || n.role != Leader {
		n.mu.Unlock()
		return
	}
	peers := append([]string(nil), n.peers...)
	outgoing := make([]struct {
		peer string
		args AppendEntriesArgs
	}, 0, len(peers))

	for _, peer := range peers {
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
		outgoing = append(outgoing, struct {
			peer string
			args AppendEntriesArgs
		}{
			peer: peer,
			args: AppendEntriesArgs{
				Term:         n.currentTerm,
				LeaderID:     n.id,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: n.commitIndex,
			},
		})
	}
	n.mu.Unlock()

	for _, msg := range outgoing {
		n.transport.SendAppendEntries(n.id, msg.peer, msg.args)
	}
}

func (n *Node) HandleRequestVote(args RequestVoteArgs) (RequestVoteReply, bool) {
	n.mu.Lock()
	if n.status != StatusAlive {
		n.mu.Unlock()
		return RequestVoteReply{}, false
	}

	if args.Term < n.currentTerm {
		reply := RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
		n.mu.Unlock()
		return reply, true
	}

	steppedDown := false
	oldRole := n.role
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
		steppedDown = oldRole != Follower
	}

	lastIdx := len(n.log) - 1
	lastTerm := n.log[lastIdx].Term
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	granted := false
	if (n.votedFor == "" || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		n.electionElapsed = 0
		n.resetElectionTimeoutLocked()
		granted = true
	}
	term := n.currentTerm
	n.mu.Unlock()

	if steppedDown {
		n.emit("step_down", args.CandidateID, term, fmt.Sprintf("stepped down to follower at term %d", term))
	}
	return RequestVoteReply{Term: term, VoteGranted: granted}, true
}

func (n *Node) HandleRequestVoteReply(from string, reqTerm int, reply RequestVoteReply) {
	n.mu.Lock()
	if n.status != StatusAlive {
		n.mu.Unlock()
		return
	}

	if reply.Term > n.currentTerm {
		oldRole := n.role
		n.stepDownLocked(reply.Term)
		term := n.currentTerm
		n.mu.Unlock()
		if oldRole != Follower {
			n.emit("step_down", from, term, fmt.Sprintf("stepped down to follower at term %d", term))
		}
		return
	}

	if n.role != Candidate || n.currentTerm != reqTerm || !reply.VoteGranted {
		n.mu.Unlock()
		return
	}

	if n.votesGranted == nil {
		n.votesGranted = make(map[string]bool)
	}
	n.votesGranted[from] = true
	majority := (len(n.peers)+1)/2 + 1
	won := len(n.votesGranted) >= majority
	term := n.currentTerm
	if won {
		n.becomeLeaderLocked()
	}
	n.mu.Unlock()

	if won {
		n.emit("leader_elected", "", term, fmt.Sprintf("elected leader in term %d", term))
		n.broadcastAppendEntries()
	}
}

func (n *Node) HandleAppendEntries(args AppendEntriesArgs) (AppendEntriesReply, bool) {
	n.mu.Lock()
	if n.status != StatusAlive {
		n.mu.Unlock()
		return AppendEntriesReply{}, false
	}

	if args.Term < n.currentTerm {
		reply := AppendEntriesReply{Term: n.currentTerm, Success: false}
		n.mu.Unlock()
		return reply, true
	}

	steppedDown := false
	oldRole := n.role
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
		steppedDown = oldRole != Follower
	} else if n.role != Follower {
		n.role = Follower
		n.votesGranted = nil
		steppedDown = oldRole != Follower
	}

	n.leaderID = args.LeaderID
	n.electionElapsed = 0
	n.resetElectionTimeoutLocked()

	term := n.currentTerm
	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(n.log) || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		n.mu.Unlock()
		if steppedDown {
			n.emit("step_down", args.LeaderID, term, fmt.Sprintf("stepped down to follower at term %d", term))
		}
		return AppendEntriesReply{Term: term, Success: false}, true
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

	committedTo := 0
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
			committedTo = n.commitIndex
		}
	}
	n.mu.Unlock()

	if steppedDown {
		n.emit("step_down", args.LeaderID, term, fmt.Sprintf("stepped down to follower at term %d", term))
	}
	if committedTo > 0 {
		n.emit("commit_advanced", args.LeaderID, term, fmt.Sprintf("commitIndex -> %d", committedTo))
	}
	return AppendEntriesReply{Term: term, Success: true}, true
}

func (n *Node) HandleAppendEntriesReply(from string, args AppendEntriesArgs, reply AppendEntriesReply) {
	n.mu.Lock()
	if n.status != StatusAlive {
		n.mu.Unlock()
		return
	}

	if reply.Term > n.currentTerm {
		oldRole := n.role
		n.stepDownLocked(reply.Term)
		term := n.currentTerm
		n.mu.Unlock()
		if oldRole != Follower {
			n.emit("step_down", from, term, fmt.Sprintf("stepped down to follower at term %d", term))
		}
		return
	}

	if n.role != Leader || n.currentTerm != args.Term {
		n.mu.Unlock()
		return
	}

	committedTo := 0
	term := n.currentTerm
	if reply.Success {
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > n.matchIndex[from] {
			n.matchIndex[from] = newMatch
		}
		if newMatch+1 > n.nextIndex[from] {
			n.nextIndex[from] = newMatch + 1
		}
		committedTo = n.advanceCommitIndexLocked()
	} else {
		if n.nextIndex[from] == args.PrevLogIndex+1 && n.nextIndex[from] > 1 {
			n.nextIndex[from]--
		}
	}
	n.mu.Unlock()

	if committedTo > 0 {
		n.emit("commit_advanced", "", term, fmt.Sprintf("commitIndex -> %d", committedTo))
	}
}

func (n *Node) advanceCommitIndexLocked() int {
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
			return n.commitIndex
		}
	}
	return 0
}

func (n *Node) Propose(command string) (LogEntry, error) {
	if strings.TrimSpace(command) == "" {
		return LogEntry{}, ErrEmptyCommand
	}

	n.mu.Lock()
	if n.status != StatusAlive || n.role != Leader {
		n.mu.Unlock()
		return LogEntry{}, ErrNotLeader
	}

	entry := LogEntry{
		Index:   len(n.log),
		Term:    n.currentTerm,
		Command: command,
	}
	n.log = append(n.log, entry)
	n.mu.Unlock()

	n.emit("log_appended", "", entry.Term, fmt.Sprintf("#%d %q", entry.Index, entry.Command))
	return entry, nil
}

func (n *Node) Snapshot() NodeSnapshot {
	n.mu.Lock()
	defer n.mu.Unlock()

	entries := make([]LogEntry, len(n.log)-1)
	copy(entries, n.log[1:])

	return NodeSnapshot{
		ID:          n.id,
		Role:        n.role,
		Status:      n.status,
		Term:        n.currentTerm,
		VotedFor:    n.votedFor,
		LeaderID:    n.leaderID,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		Log:         entries,
	}
}
