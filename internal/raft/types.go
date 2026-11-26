package raft

import (
	"encoding/json"
	"errors"
	"time"
)

// Role represents a Raft node's state in Figure 2.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

// String returns the human-readable name of the role.
func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// MarshalJSON serializes Role as its string name.
func (r Role) MarshalJSON() ([]byte, error) {
	return json.Marshal(r.String())
}

// LogEntry is a single replicated state machine command in the Raft log.
type LogEntry struct {
	Index   int    `json:"index"`
	Term    int    `json:"term"`
	Command string `json:"command"`
}

// RequestVoteArgs matches Figure 2 RequestVote RPC arguments.
type RequestVoteArgs struct {
	Term         int
	CandidateID  string
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply matches Figure 2 RequestVote RPC results.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs matches Figure 2 AppendEntries RPC arguments.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply matches Figure 2 AppendEntries RPC results.
type AppendEntriesReply struct {
	Term    int
	Success bool
}

var (
	ErrNotLeader    = errors.New("node is not the leader")
	ErrNoLeader     = errors.New("no leader currently elected")
	ErrEmptyCommand = errors.New("command must not be empty")
)

// NodeSnapshot is an immutable JSON-serializable view of a single Raft node.
type NodeSnapshot struct {
	ID          string     `json:"id"`
	Role        Role       `json:"role"`
	Term        int        `json:"term"`
	VotedFor    string     `json:"votedFor"`
	LeaderID    string     `json:"leaderId"`
	CommitIndex int        `json:"commitIndex"`
	LastApplied int        `json:"lastApplied"`
	Log         []LogEntry `json:"log"`
}

// ClusterSnapshot is an immutable JSON-serializable view of the 3-node cluster.
type ClusterSnapshot struct {
	Tick      int64          `json:"tick"`
	LeaderID  string         `json:"leaderId"`
	Timestamp time.Time      `json:"timestamp"`
	Nodes     []NodeSnapshot `json:"nodes"`
}
