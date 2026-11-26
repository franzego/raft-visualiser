package raft

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
)

type Transport interface {
	SendRequestVote(from, to string, args RequestVoteArgs)
	SendAppendEntries(from, to string, args AppendEntriesArgs)
}

type link struct {
	from string
	to   string
}

type rpcKind string

const (
	rpcRequestVote        rpcKind = "RequestVote"
	rpcRequestVoteReply   rpcKind = "RequestVoteReply"
	rpcAppendEntries      rpcKind = "AppendEntries"
	rpcAppendEntriesReply rpcKind = "AppendEntriesReply"
)

type queuedRPC struct {
	id          int64
	kind        rpcKind
	from        string
	to          string
	term        int
	reqTerm     int
	sendTick    int64
	deliverTick int64
	rvArgs      RequestVoteArgs
	rvReply     RequestVoteReply
	aeArgs      AppendEntriesArgs
	aeReply     AppendEntriesReply
}

type EventSink func(kind, nodeID, peerID string, term int, detail string)

type LocalTransport struct {
	mu            sync.Mutex
	nodes         map[string]*Node
	dropped       map[link]bool
	dropProb      float64
	delayProb     float64
	maxDelayTicks int
	rng           *rand.Rand
	currentTick   int64
	nextMsgID     int64
	queue         []queuedRPC
	onEvent       EventSink
}

func NewLocalTransport(seed int64, onEvent EventSink) *LocalTransport {
	if seed == 0 {
		seed = 1
	}
	return &LocalTransport{
		nodes:   make(map[string]*Node),
		dropped: make(map[link]bool),
		rng:     rand.New(rand.NewSource(seed)),
		onEvent: onEvent,
	}
}

func (t *LocalTransport) Register(node *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.nodes[node.id] = node
}

func (t *LocalTransport) SetTick(tick int64) {
	t.mu.Lock()
	t.currentTick = tick
	t.mu.Unlock()
}

func (t *LocalTransport) SetDrop(from, to string, drop bool) {
	t.mu.Lock()
	if drop {
		t.dropped[link{from: from, to: to}] = true
	} else {
		delete(t.dropped, link{from: from, to: to})
	}
	t.mu.Unlock()
}

func (t *LocalTransport) SetSymmetricDrop(a, b string, drop bool) {
	t.mu.Lock()
	if drop {
		t.dropped[link{from: a, to: b}] = true
		t.dropped[link{from: b, to: a}] = true
	} else {
		delete(t.dropped, link{from: a, to: b})
		delete(t.dropped, link{from: b, to: a})
	}
	t.mu.Unlock()
}

func (t *LocalTransport) Isolate(id string) {
	t.mu.Lock()
	for peerID := range t.nodes {
		if peerID == id {
			continue
		}
		t.dropped[link{from: id, to: peerID}] = true
		t.dropped[link{from: peerID, to: id}] = true
	}
	t.mu.Unlock()
}

func (t *LocalTransport) Reconnect(id string) {
	t.mu.Lock()
	for peerID := range t.nodes {
		if peerID == id {
			continue
		}
		delete(t.dropped, link{from: id, to: peerID})
		delete(t.dropped, link{from: peerID, to: id})
	}
	t.mu.Unlock()
}

func (t *LocalTransport) PartitionGroups(groups [][]string) {
	t.mu.Lock()
	clear(t.dropped)

	groupOf := make(map[string]int, len(t.nodes))
	for id := range t.nodes {
		groupOf[id] = -1
	}
	for gIdx, g := range groups {
		for _, id := range g {
			if _, ok := t.nodes[id]; ok {
				groupOf[id] = gIdx
			}
		}
	}

	nextUnlisted := len(groups)
	for id, g := range groupOf {
		if g == -1 {
			groupOf[id] = nextUnlisted
			nextUnlisted++
		}
	}

	for from := range t.nodes {
		for to := range t.nodes {
			if from == to {
				continue
			}
			if groupOf[from] != groupOf[to] {
				t.dropped[link{from: from, to: to}] = true
			}
		}
	}
	t.mu.Unlock()
}

func (t *LocalTransport) HealPartitions() {
	t.mu.Lock()
	clear(t.dropped)
	t.mu.Unlock()
}

func (t *LocalTransport) SetNetworkFaults(dropProb, delayProb float64, maxDelayTicks int) {
	t.mu.Lock()
	t.dropProb = clampProb(dropProb)
	t.delayProb = clampProb(delayProb)
	if maxDelayTicks < 0 {
		maxDelayTicks = 0
	} else if maxDelayTicks > 20 {
		maxDelayTicks = 20
	}
	t.maxDelayTicks = maxDelayTicks
	t.mu.Unlock()
}

func (t *LocalTransport) HealAll() {
	t.mu.Lock()
	clear(t.dropped)
	t.dropProb = 0
	t.delayProb = 0
	t.maxDelayTicks = 0
	t.mu.Unlock()
}

func (t *LocalTransport) DropQueuedForNode(id string) {
	t.mu.Lock()
	filtered := t.queue[:0]
	for _, msg := range t.queue {
		if msg.from == id || msg.to == id {
			continue
		}
		filtered = append(filtered, msg)
	}
	t.queue = filtered
	t.mu.Unlock()
}

func (t *LocalTransport) State() ChaosState {
	t.mu.Lock()
	defer t.mu.Unlock()

	links := make([]LinkFault, 0, len(t.dropped))
	for l := range t.dropped {
		links = append(links, LinkFault{From: l.from, To: l.to})
	}
	slices.SortFunc(links, func(a, b LinkFault) int {
		if c := strings.Compare(a.From, b.From); c != 0 {
			return c
		}
		return strings.Compare(a.To, b.To)
	})

	inFlight := make([]InFlightRPC, 0)
	for _, msg := range t.queue {
		if msg.deliverTick > t.currentTick {
			inFlight = append(inFlight, InFlightRPC{
				ID:          msg.id,
				From:        msg.from,
				To:          msg.to,
				Kind:        string(msg.kind),
				Term:        msg.term,
				SendTick:    msg.sendTick,
				DeliverTick: msg.deliverTick,
			})
		}
	}

	return ChaosState{
		DroppedLinks:  links,
		DropProb:      t.dropProb,
		DelayProb:     t.delayProb,
		MaxDelayTicks: t.maxDelayTicks,
		InFlight:      inFlight,
	}
}

func (t *LocalTransport) SendRequestVote(from, to string, args RequestVoteArgs) {
	t.enqueue(queuedRPC{
		kind:   rpcRequestVote,
		from:   from,
		to:     to,
		term:   args.Term,
		rvArgs: args,
	})
}

func (t *LocalTransport) SendAppendEntries(from, to string, args AppendEntriesArgs) {
	if len(args.Entries) > 0 {
		copied := make([]LogEntry, len(args.Entries))
		copy(copied, args.Entries)
		args.Entries = copied
	}
	t.enqueue(queuedRPC{
		kind:   rpcAppendEntries,
		from:   from,
		to:     to,
		term:   args.Term,
		aeArgs: args,
	})
}

func (t *LocalTransport) enqueue(msg queuedRPC) {
	t.mu.Lock()
	fromNode := t.nodes[msg.from]
	toNode := t.nodes[msg.to]
	t.mu.Unlock()

	if fromNode == nil || toNode == nil {
		return
	}
	if fromNode.Status() != StatusAlive || toNode.Status() != StatusAlive {
		return
	}

	var eventKind, eventDetail string
	var sink EventSink

	t.mu.Lock()
	sink = t.onEvent
	if t.dropped[link{from: msg.from, to: msg.to}] {
		eventKind = "rpc_dropped"
		eventDetail = fmt.Sprintf("%s dropped (partition)", msg.kind)
		t.mu.Unlock()
		if sink != nil {
			sink(eventKind, msg.from, msg.to, msg.term, eventDetail)
		}
		return
	}
	if t.dropProb > 0 && t.rng.Float64() < t.dropProb {
		eventKind = "rpc_dropped"
		eventDetail = fmt.Sprintf("%s dropped (p=%.2f)", msg.kind, t.dropProb)
		t.mu.Unlock()
		if sink != nil {
			sink(eventKind, msg.from, msg.to, msg.term, eventDetail)
		}
		return
	}

	delay := 0
	if t.delayProb > 0 && t.maxDelayTicks > 0 && t.rng.Float64() < t.delayProb {
		delay = 1 + t.rng.Intn(t.maxDelayTicks)
		eventKind = "rpc_delayed"
		eventDetail = fmt.Sprintf("%s delayed +%dt", msg.kind, delay)
	}

	t.nextMsgID++
	msg.id = t.nextMsgID
	msg.sendTick = t.currentTick
	msg.deliverTick = t.currentTick + int64(delay)
	t.queue = append(t.queue, msg)
	t.mu.Unlock()

	if sink != nil && eventKind != "" {
		sink(eventKind, msg.from, msg.to, msg.term, eventDetail)
	}
}

func (t *LocalTransport) DeliverDue(tick int64) {
	for range 16 {
		t.mu.Lock()
		t.currentTick = tick
		var due []queuedRPC
		remaining := t.queue[:0]
		for _, msg := range t.queue {
			if msg.deliverTick <= tick {
				due = append(due, msg)
			} else {
				remaining = append(remaining, msg)
			}
		}
		t.queue = remaining
		t.mu.Unlock()

		if len(due) == 0 {
			return
		}

		for _, msg := range due {
			t.mu.Lock()
			target := t.nodes[msg.to]
			t.mu.Unlock()
			if target == nil {
				continue
			}

			switch msg.kind {
			case rpcRequestVote:
				if reply, ok := target.HandleRequestVote(msg.rvArgs); ok {
					t.enqueue(queuedRPC{
						kind:    rpcRequestVoteReply,
						from:    msg.to,
						to:      msg.from,
						term:    msg.rvArgs.Term,
						reqTerm: msg.rvArgs.Term,
						rvReply: reply,
					})
				}
			case rpcRequestVoteReply:
				target.HandleRequestVoteReply(msg.from, msg.reqTerm, msg.rvReply)
			case rpcAppendEntries:
				if reply, ok := target.HandleAppendEntries(msg.aeArgs); ok {
					t.enqueue(queuedRPC{
						kind:    rpcAppendEntriesReply,
						from:    msg.to,
						to:      msg.from,
						term:    msg.aeArgs.Term,
						aeArgs:  msg.aeArgs,
						aeReply: reply,
					})
				}
			case rpcAppendEntriesReply:
				target.HandleAppendEntriesReply(msg.from, msg.aeArgs, msg.aeReply)
			}
		}
	}
}

func clampProb(p float64) float64 {
	if p < 0 {
		return 0
	}
	if p > 1 {
		return 1
	}
	return p
}
