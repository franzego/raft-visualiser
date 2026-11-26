# Raft Consensus Visualizer & Chaos Playground

A 3-node Raft consensus cluster implemented in Go following **Figure 2** of the original Raft paper (*In Search of an Understandable Consensus Algorithm*, Ongaro & Ousterhout), wired over WebSockets to an interactive browser UI for injecting faults and observing elections, log replication in real time.

---

## How It Was Implemented

### 1. Minimal Raft Core (Based on the raft paper specifically Figure 2)
The `internal/raft` package sticks strictly to the core paper without the etcd-specific extensions (no PreVote, ReadIndex, snapshots, or joint consensus):
- **1-indexed log with sentinel**: Each node initializes `log` with `{Index: 0, Term: 0}` so `log[i].Index == i` always holds internally while snapshots expose `log[1:]`.
- **Up-to-date log check & conflict resolution**: `HandleRequestVote` enforces `(LastLogTerm > lastTerm) || (LastLogTerm == lastTerm && LastLogIndex >= lastIdx)`. `HandleAppendEntries` verifies `PrevLogIndex`/`PrevLogTerm` and only truncates conflicting suffixes on term mismatch—preserving longer already-matching suffixes.
- **Section 5.4.2 commit safety**: `advanceCommitIndexLocked` only advances `commitIndex` by counting replicas for entries whose `Term == currentTerm`; older-term entries are committed indirectly once a current-term entry reaches a majority.

### 2. Tick-Driven Logical Clock & Fault-Injecting Transport
Instead of spawning per-node `time.Timer` goroutines or calling `time.Sleep`:
- Each `Node` advances via `Tick()`, separating **state transitions** from **wall-clock time**. Live mode drives `Cluster.Tick()` every `50ms` (`HeartbeatInterval: 3`, randomized `ElectionMin..ElectionMax: 10..20`), while unit tests step `Cluster.Tick()` directly.
- `LocalTransport` routes `RequestVote`, `AppendEntries`, and their replies through a tick-scheduled queue (`deliverTick = currentTick + delay`).
  - When `DelayProb == 0`, messages flush in waves within the same `DeliverDue(tick)` call.
  - When `DelayProb > 0`, delayed RPCs stay in `queue` until `deliverTick` and are exposed in `ChaosState.InFlight` so the topology canvas can animate in-flight packets.
  - Directed link maps (`dropped[link{from, to}]`) allow both symmetric group partitions and asymmetric one-way cuts (`A -> B` dropped while `B -> A` stays open).

### 3. Node Lifecycle (`Pause` vs `Kill` / `Restart`)
- **`Pause`**: Freezes `Tick()` and drops RPCs while keeping both persistent and volatile state intact (simulating a GC pause or frozen VM).
- **`Kill` → `Restart`**: Drops in-flight messages for the node and transitions it to `Dead`. On `Restart`, **persistent state** (`currentTerm`, `votedFor`, `log`) is preserved while **volatile state** (`role = Follower`, `leaderID = ""`, `commitIndex = 0`, `lastApplied = 0`, `nextIndex`, `matchIndex`) resets per Figure 2 so the node rejoins cleanly and catches up from the current leader.

---

## What Was Learned

1. **Logical ticks beat wall-clock timers for testing consensus**: Driving elections, heartbeats, and delayed RPCs from an explicit `Tick()` counter eliminated timing flakiness (`0.00s` per test under `-race -count=3`) while using the exact same state machine in production mode.
2. **Asynchronous/delayed RPCs expose subtle Figure 2 edge cases**:
   - **Duplicate delayed votes**: Storing granted votes in a `votesGranted map[string]bool` set per term prevents a delayed duplicate `RequestVoteReply` from double-counting toward majority.
   - **Stale failed `AppendEntriesReply`**: Decrementing `nextIndex[peer]` only when `n.nextIndex[peer] == args.PrevLogIndex + 1` prevents older delayed rejections from regressing `nextIndex` repeatedly.
   - **Never hold node locks across RPCs**: Separating request/reply handling into `LocalTransport` waves ensures `Node.mu` and `LocalTransport.mu` never nest in conflicting orders.
3. **Asymmetric partitions test leader stability intuitively**: Cutting only `Leader -> Follower` lets you watch heartbeats fail and replication lag grow on one follower while `Follower -> Leader` stays open, versus cutting `Follower -> Leader` where the follower receives heartbeats but its ACKs never reach the leader.
4. **Decoupling WebSocket ingestion from `requestAnimationFrame` keeps the UI smooth**: Parsing snapshots without touching the DOM in `onmessage` and diffing per-node keys/log signatures in the animation loop keeps updates snappy even under rapid heartbeats and packet-drop bursts.

---


## Quick Start & Testing

### Run the Visualizer
Requires Go 1.25+ (if installed under `/usr/local/go/bin`, ensure it is on `PATH`):

```bash
go run ./cmd/server -addr :8080 -web-dir web -tick 50ms
```

Open `http://localhost:8080` in your browser:
- **Click any node** on the SVG topology canvas to select it and trigger `Kill`, `Pause`, `Restart`, `Isolate`, or `Reconnect`.
- **Click any directional arrow** between two nodes to toggle an asymmetric packet drop on that link.
- **Adjust the sliders** for probabilistic drops/delays and watch delayed packets traverse edges, `commitIndex` lines diverge/converge, and structured Raft events stream live.

### Run Automated Tests
```bash
go test -v -race -count=3 ./...
go vet ./...
```
