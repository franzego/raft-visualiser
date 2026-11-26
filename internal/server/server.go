package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"raft-visualiser/internal/raft"
)

type cmdRequest struct {
	Command string `json:"command"`
}

type cmdResponse struct {
	OK       bool   `json:"ok"`
	LeaderID string `json:"leaderId,omitempty"`
	Index    int    `json:"index,omitempty"`
	Term     int    `json:"term,omitempty"`
	Command  string `json:"command,omitempty"`
	Error    string `json:"error,omitempty"`
}

type partitionRequest struct {
	Action      string     `json:"action"`
	NodeID      string     `json:"nodeId"`
	Groups      [][]string `json:"groups"`
	From        string     `json:"from"`
	To          string     `json:"to"`
	Drop        bool       `json:"drop"`
	Symmetric   bool       `json:"symmetric"`
	ResetFaults bool       `json:"resetFaults"`
}

type killRequest struct {
	NodeID string `json:"nodeId"`
	Action string `json:"action"`
}

type networkRequest struct {
	DropProb      float64 `json:"dropProb"`
	DelayProb     float64 `json:"delayProb"`
	MaxDelayTicks int     `json:"maxDelayTicks"`
}

type chaosResponse struct {
	OK     bool            `json:"ok"`
	Action string          `json:"action,omitempty"`
	NodeID string          `json:"nodeId,omitempty"`
	Status string          `json:"status,omitempty"`
	Chaos  raft.ChaosState `json:"chaos,omitempty"`
	Error  string          `json:"error,omitempty"`
}

func NewHandler(cluster *raft.Cluster, hub *Hub, webDir string) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/ws", hub.ServeWS)

	mux.HandleFunc("/cmd", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, cmdResponse{OK: false, Error: "method not allowed; use POST"})
			return
		}

		var req cmdRequest
		if !decodeJSONBody(w, r, &req) {
			writeJSON(w, http.StatusBadRequest, cmdResponse{OK: false, Error: "invalid JSON body"})
			return
		}

		cmd := strings.TrimSpace(req.Command)
		if cmd == "" {
			writeJSON(w, http.StatusBadRequest, cmdResponse{OK: false, Error: "command must not be empty"})
			return
		}

		entry, leaderID, err := cluster.SubmitCommand(cmd)
		if err != nil {
			if errors.Is(err, raft.ErrNoLeader) || errors.Is(err, raft.ErrNotLeader) {
				writeJSON(w, http.StatusServiceUnavailable, cmdResponse{OK: false, Error: "no leader currently elected"})
				return
			}
			writeJSON(w, http.StatusBadRequest, cmdResponse{OK: false, Error: err.Error()})
			return
		}

		writeJSON(w, http.StatusOK, cmdResponse{
			OK:       true,
			LeaderID: leaderID,
			Index:    entry.Index,
			Term:     entry.Term,
			Command:  entry.Command,
		})
	})

	mux.HandleFunc("/chaos/partition", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, chaosResponse{OK: false, Error: "method not allowed; use POST"})
			return
		}

		var req partitionRequest
		if !decodeJSONBody(w, r, &req) {
			writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "invalid JSON body"})
			return
		}

		action := strings.ToLower(strings.TrimSpace(req.Action))
		if action == "" {
			switch {
			case len(req.Groups) > 0:
				action = "partition"
			case req.From != "" && req.To != "":
				action = "link"
			case req.NodeID != "":
				action = "isolate"
			}
		}

		var err error
		targetNode := req.NodeID
		switch action {
		case "isolate":
			if req.NodeID == "" {
				writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "nodeId is required"})
				return
			}
			targetNode, err = cluster.IsolateNode(req.NodeID)
		case "reconnect":
			if req.NodeID == "" {
				writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "nodeId is required"})
				return
			}
			err = cluster.ReconnectNode(req.NodeID)
		case "partition":
			if len(req.Groups) == 0 {
				writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "groups must not be empty"})
				return
			}
			err = cluster.PartitionGroups(req.Groups)
		case "link":
			if req.From == "" || req.To == "" || req.From == req.To {
				writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "valid distinct from and to nodeIds are required"})
				return
			}
			err = cluster.SetLinkDrop(req.From, req.To, req.Drop, req.Symmetric)
		case "heal":
			if req.ResetFaults {
				cluster.HealAll()
			} else {
				cluster.HealPartitions()
			}
		default:
			writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "invalid action; use isolate, reconnect, partition, link, or heal"})
			return
		}

		if err != nil {
			writeRaftError(w, err)
			return
		}

		writeJSON(w, http.StatusOK, chaosResponse{
			OK:     true,
			Action: action,
			NodeID: targetNode,
			Chaos:  cluster.Transport().State(),
		})
	})

	mux.HandleFunc("/chaos/kill", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, chaosResponse{OK: false, Error: "method not allowed; use POST"})
			return
		}

		var req killRequest
		if !decodeJSONBody(w, r, &req) {
			writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "invalid JSON body"})
			return
		}

		if strings.TrimSpace(req.NodeID) == "" {
			writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "nodeId is required"})
			return
		}

		action := strings.ToLower(strings.TrimSpace(req.Action))
		if action == "" {
			action = "kill"
		}

		var targetID string
		var err error
		switch action {
		case "kill":
			targetID, err = cluster.KillNode(req.NodeID)
		case "pause":
			targetID, err = cluster.PauseNode(req.NodeID)
		case "restart":
			targetID, err = cluster.RestartNode(req.NodeID)
		default:
			writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "invalid action; use kill, pause, or restart"})
			return
		}

		if err != nil {
			writeRaftError(w, err)
			return
		}

		status := ""
		if node := cluster.Node(targetID); node != nil {
			status = node.Status().String()
		}

		writeJSON(w, http.StatusOK, chaosResponse{
			OK:     true,
			Action: action,
			NodeID: targetID,
			Status: status,
			Chaos:  cluster.Transport().State(),
		})
	})

	mux.HandleFunc("/chaos/network", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, chaosResponse{OK: false, Error: "method not allowed; use POST"})
			return
		}

		var req networkRequest
		if !decodeJSONBody(w, r, &req) {
			writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "invalid JSON body"})
			return
		}

		if req.DropProb < 0 || req.DropProb > 1 || req.DelayProb < 0 || req.DelayProb > 1 {
			writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "dropProb and delayProb must be between 0 and 1"})
			return
		}
		if req.MaxDelayTicks < 0 || req.MaxDelayTicks > 20 {
			writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: "maxDelayTicks must be between 0 and 20"})
			return
		}

		cluster.SetNetworkFaults(req.DropProb, req.DelayProb, req.MaxDelayTicks)
		writeJSON(w, http.StatusOK, chaosResponse{
			OK:     true,
			Action: "network",
			Chaos:  cluster.Transport().State(),
		})
	})

	mux.HandleFunc("/chaos/heal", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, chaosResponse{OK: false, Error: "method not allowed; use POST"})
			return
		}

		cluster.HealAll()
		writeJSON(w, http.StatusOK, chaosResponse{
			OK:     true,
			Action: "heal",
			Chaos:  cluster.Transport().State(),
		})
	})

	fileServer := http.FileServer(http.Dir(webDir))
	mux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		fileServer.ServeHTTP(w, r)
	}))

	return mux
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	defer r.Body.Close()
	return json.NewDecoder(r.Body).Decode(dst) == nil
}

func writeRaftError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, raft.ErrNoLeader):
		writeJSON(w, http.StatusServiceUnavailable, chaosResponse{OK: false, Error: err.Error()})
	case errors.Is(err, raft.ErrNodeNotFound):
		writeJSON(w, http.StatusNotFound, chaosResponse{OK: false, Error: err.Error()})
	default:
		writeJSON(w, http.StatusBadRequest, chaosResponse{OK: false, Error: err.Error()})
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
