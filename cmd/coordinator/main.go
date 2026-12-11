// Command coordinator runs the Coordinator gateway (see
// internal/coordinator). Usage: coordinator -config coordinator.json
// Multiple replicas share state via the MariaDB store; the JSON store
// is single-process local development only.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/BartekTao/conductor-multi-group-architecture/internal/coordinator"
)

func main() {
	configPath := flag.String("config", "coordinator.json", "path to coordinator config JSON")
	flag.Parse()

	data, err := os.ReadFile(*configPath)
	if err != nil {
		log.Fatalf("read config: %v", err)
	}
	var cfg coordinator.Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		log.Fatalf("parse config: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		log.Fatalf("invalid config: %v", err)
	}
	store, err := cfg.OpenStore()
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer store.Close()
	for _, g := range cfg.Groups {
		log.Printf("group %s -> %s", g.Name, g.BaseURL)
	}
	coord := coordinator.New(cfg, store)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	coord.StartCleanup(ctx)
	srv := &http.Server{Addr: cfg.Listen, Handler: coord.Handler()}
	go func() {
		<-ctx.Done()
		srv.Close()
	}()
	log.Printf("coordinator listening on %s store=%s apiAuth=%v admin=%v",
		cfg.Listen, cfg.StoreType, len(cfg.APIKeys) > 0, len(cfg.AdminAPIKeys) > 0)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
