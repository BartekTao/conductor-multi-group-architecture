// Command worker runs the example MVP-3 worker from a JSON config.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/BartekTao/conductor-multi-group-architecture/internal/worker"
)

func main() {
	cfgPath := flag.String("config", "worker.json", "path to JSON config")
	flag.Parse()
	data, err := os.ReadFile(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}
	var cfg worker.Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		log.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := worker.New(cfg).Run(ctx); err != nil {
		log.Fatal(err)
	}
}
