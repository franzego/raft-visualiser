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

// NewHandler wires the WebSocket stream, POST /cmd endpoint, and static web assets.
func NewHandler(cluster *raft.Cluster, hub *Hub, webDir string) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/ws", hub.ServeWS)

	mux.HandleFunc("/cmd", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, cmdResponse{
				OK:    false,
				Error: "method not allowed; use POST",
			})
			return
		}

		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		defer r.Body.Close()

		var req cmdRequest
		dec := json.NewDecoder(r.Body)
		if err := dec.Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, cmdResponse{
				OK:    false,
				Error: "invalid JSON body",
			})
			return
		}

		cmd := strings.TrimSpace(req.Command)
		if cmd == "" {
			writeJSON(w, http.StatusBadRequest, cmdResponse{
				OK:    false,
				Error: "command must not be empty",
			})
			return
		}

		entry, leaderID, err := cluster.SubmitCommand(cmd)
		if err != nil {
			if errors.Is(err, raft.ErrNoLeader) || errors.Is(err, raft.ErrNotLeader) {
				writeJSON(w, http.StatusServiceUnavailable, cmdResponse{
					OK:    false,
					Error: "no leader currently elected",
				})
				return
			}
			writeJSON(w, http.StatusBadRequest, cmdResponse{
				OK:    false,
				Error: err.Error(),
			})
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

	fileServer := http.FileServer(http.Dir(webDir))
	mux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		fileServer.ServeHTTP(w, r)
	}))

	return mux
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
