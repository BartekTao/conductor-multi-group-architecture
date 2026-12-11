// Command notify runs the MVP-3 Notify service from a JSON config.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/BartekTao/conductor-multi-group-architecture/internal/notify"
)

func main() {
	cfgPath := flag.String("config", "notify.json", "path to JSON config")
	flag.Parse()
	data, err := os.ReadFile(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}
	var cfg notify.Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		log.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := notify.New(cfg).Run(ctx); err != nil {
		log.Fatal(err)
	}
}
