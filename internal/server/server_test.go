package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"raft-visualiser/internal/raft"
)

func newTestServerHandler(t *testing.T) (*raft.Cluster, http.Handler) {
	t.Helper()
	hub := NewHub()
	cluster := raft.NewCluster(raft.ClusterConfig{
		HeartbeatInterval: 2,
		ElectionMin:       10,
		ElectionMax:       16,
		InitialElectionTimeouts: map[string]int{
			"node-1": 4,
			"node-2": 10,
			"node-3": 14,
		},
		Seed:       42,
		OnSnapshot: hub.Broadcast,
	})
	for range 4 {
		cluster.Tick()
	}
	return cluster, NewHandler(cluster, hub, ".")
}

func doPOST(t *testing.T, h http.Handler, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestCmdEndpoint(t *testing.T) {
	_, h := newTestServerHandler(t)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/cmd", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}

	rec = doPOST(t, h, "/cmd", `{"command": "  "}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty command, got %d", rec.Code)
	}

	rec = doPOST(t, h, "/cmd", `{"command": "set x=1"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp cmdResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response failed: %v", err)
	}
	if !resp.OK || resp.LeaderID != "node-1" || resp.Index != 1 || resp.Term != 1 {
		t.Fatalf("unexpected cmd response: %+v", resp)
	}
}

func TestChaosKillEndpoints(t *testing.T) {
	c, h := newTestServerHandler(t)

	rec := doPOST(t, h, "/chaos/kill", `{"nodeId": "leader", "action": "kill"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 killing leader, got %d: %s", rec.Code, rec.Body.String())
	}
	var resp chaosResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if resp.NodeID != "node-1" || resp.Status != "Dead" {
		t.Fatalf("expected node-1 Dead, got %+v", resp)
	}

	rec = doPOST(t, h, "/chaos/kill", `{"nodeId": "node-1", "action": "restart"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 restarting node-1, got %d", rec.Code)
	}
	if c.Node("node-1").Status() != raft.StatusAlive {
		t.Fatalf("expected node-1 Alive after restart")
	}

	rec = doPOST(t, h, "/chaos/kill", `{"nodeId": "node-2", "action": "pause"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 pausing node-2, got %d", rec.Code)
	}
	if c.Node("node-2").Status() != raft.StatusPaused {
		t.Fatalf("expected node-2 Paused")
	}

	rec = doPOST(t, h, "/chaos/kill", `{"nodeId": "node-99", "action": "kill"}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown node, got %d", rec.Code)
	}
}

func TestChaosPartitionNetworkAndHealEndpoints(t *testing.T) {
	c, h := newTestServerHandler(t)

	rec := doPOST(t, h, "/chaos/partition", `{"action": "link", "from": "node-1", "to": "node-3", "drop": true, "symmetric": false}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for asymmetric link drop, got %d: %s", rec.Code, rec.Body.String())
	}
	if got := len(c.Transport().State().DroppedLinks); got != 1 {
		t.Fatalf("expected 1 directed dropped link, got %d", got)
	}

	rec = doPOST(t, h, "/chaos/partition", `{"action": "partition", "groups": [["node-1"], ["node-2", "node-3"]]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for partition groups, got %d: %s", rec.Code, rec.Body.String())
	}
	if got := len(c.Transport().State().DroppedLinks); got != 4 {
		t.Fatalf("expected 4 directed links cut between 1 and {2,3}, got %d", got)
	}

	rec = doPOST(t, h, "/chaos/network", `{"dropProb": 0.2, "delayProb": 0.4, "maxDelayTicks": 3}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for network faults, got %d: %s", rec.Code, rec.Body.String())
	}
	st := c.Transport().State()
	if st.DropProb != 0.2 || st.DelayProb != 0.4 || st.MaxDelayTicks != 3 {
		t.Fatalf("unexpected network fault state: %+v", st)
	}

	rec = doPOST(t, h, "/chaos/network", `{"dropProb": 1.5}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid dropProb, got %d", rec.Code)
	}

	rec = doPOST(t, h, "/chaos/partition", `{"action": "heal"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for partition heal, got %d", rec.Code)
	}
	if got := len(c.Transport().State().DroppedLinks); got != 0 {
		t.Fatalf("expected 0 dropped links after partition heal, got %d", got)
	}

	rec = doPOST(t, h, "/chaos/heal", `{}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for full heal, got %d", rec.Code)
	}
	st = c.Transport().State()
	if st.DropProb != 0 || st.DelayProb != 0 || st.MaxDelayTicks != 0 {
		t.Fatalf("expected all faults cleared after /chaos/heal, got %+v", st)
	}
}
