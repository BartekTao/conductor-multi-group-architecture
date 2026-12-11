// Command coordinator runs the Coordinator gateway (see
// internal/coordinator). Usage: coordinator -config coordinator.json
package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"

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
	store, err := coordinator.OpenStore(cfg.StateFile)
	if err != nil {
		log.Fatalf("open state: %v", err)
	}
	for _, g := range cfg.Groups {
		log.Printf("group %s -> %s", g.Name, g.BaseURL)
	}
	log.Printf("coordinator listening on %s", cfg.Listen)
	log.Fatal(http.ListenAndServe(cfg.Listen, coordinator.New(cfg, store).Handler()))
}
