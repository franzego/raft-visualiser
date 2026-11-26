package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"raft-visualiser/internal/raft"
	"raft-visualiser/internal/server"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	webDir := flag.String("web-dir", "web", "directory containing static web assets")
	tickInterval := flag.Duration("tick", 50*time.Millisecond, "Raft tick interval")
	flag.Parse()

	hub := server.NewHub()
	cluster := raft.NewCluster(raft.ClusterConfig{
		HeartbeatInterval: 3,
		ElectionMin:       10,
		ElectionMax:       20,
		OnSnapshot:        hub.Broadcast,
	})
	hub.Broadcast(cluster.Snapshot())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go cluster.Run(ctx, *tickInterval)

	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           server.NewHandler(cluster, hub, *webDir),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
		hub.Close()
	}()

	log.Printf("Raft visualizer listening on http://localhost%s (web=%s, tick=%s)", *addr, *webDir, *tickInterval)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("server failed: %v", err)
	}
}
