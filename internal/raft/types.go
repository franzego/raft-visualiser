package raft

import (
	"encoding/json"
	"errors"
	"time"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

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

func (r Role) MarshalJSON() ([]byte, error) {
	return json.Marshal(r.String())
}

type NodeStatus int

const (
	StatusAlive NodeStatus = iota
	StatusPaused
	StatusDead
)

func (s NodeStatus) String() string {
	switch s {
	case StatusAlive:
		return "Alive"
	case StatusPaused:
		return "Paused"
	case StatusDead:
		return "Dead"
	default:
		return "Unknown"
	}
}

func (s NodeStatus) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}

type LogEntry struct {
	Index   int    `json:"index"`
	Term    int    `json:"term"`
	Command string `json:"command"`
}

type RequestVoteArgs struct {
	Term         int
	CandidateID  string
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

var (
	ErrNotLeader    = errors.New("node is not the leader")
	ErrNoLeader     = errors.New("no leader currently elected")
	ErrEmptyCommand = errors.New("command must not be empty")
	ErrNodeNotFound = errors.New("node not found")
)

type ClusterEvent struct {
	Seq       int64     `json:"seq"`
	Tick      int64     `json:"tick"`
	Timestamp time.Time `json:"timestamp"`
	Kind      string    `json:"kind"`
	NodeID    string    `json:"nodeId,omitempty"`
	PeerID    string    `json:"peerId,omitempty"`
	Term      int       `json:"term,omitempty"`
	Detail    string    `json:"detail"`
}

type LinkFault struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type InFlightRPC struct {
	ID          int64  `json:"id"`
	From        string `json:"from"`
	To          string `json:"to"`
	Kind        string `json:"kind"`
	Term        int    `json:"term"`
	SendTick    int64  `json:"sendTick"`
	DeliverTick int64  `json:"deliverTick"`
}

type ChaosState struct {
	DroppedLinks  []LinkFault   `json:"droppedLinks"`
	DropProb      float64       `json:"dropProb"`
	DelayProb     float64       `json:"delayProb"`
	MaxDelayTicks int           `json:"maxDelayTicks"`
	InFlight      []InFlightRPC `json:"inFlight"`
}

type CommitPoint struct {
	Tick         int64          `json:"tick"`
	Term         int            `json:"term"`
	LeaderID     string         `json:"leaderId"`
	LeaderCommit int            `json:"leaderCommit"`
	Commits      map[string]int `json:"commits"`
}

type NodeSnapshot struct {
	ID             string     `json:"id"`
	Role           Role       `json:"role"`
	Status         NodeStatus `json:"status"`
	Term           int        `json:"term"`
	VotedFor       string     `json:"votedFor"`
	LeaderID       string     `json:"leaderId"`
	CommitIndex    int        `json:"commitIndex"`
	LastApplied    int        `json:"lastApplied"`
	ReplicationLag int        `json:"replicationLag"`
	CommitLag      int        `json:"commitLag"`
	Log            []LogEntry `json:"log"`
}

type ClusterSnapshot struct {
	Tick               int64          `json:"tick"`
	LeaderID           string         `json:"leaderId"`
	Timestamp          time.Time      `json:"timestamp"`
	SplitBrainDetected bool           `json:"splitBrainDetected"`
	Nodes              []NodeSnapshot `json:"nodes"`
	Chaos              ChaosState     `json:"chaos"`
	Events             []ClusterEvent `json:"events"`
	CommitHistory      []CommitPoint  `json:"commitHistory"`
}
