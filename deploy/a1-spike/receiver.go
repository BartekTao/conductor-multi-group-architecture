// A1 spike receiver: records every HTTP request as one JSON line
// (timestamp, method, path, headers, raw body) for offline analysis.
// Stdlib only; not the MVP-3 Notify service.
package main

import (
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18090", "listen address")
	out := flag.String("out", "events.jsonl", "output JSONL file (append)")
	flag.Parse()

	f, err := os.OpenFile(*out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	var mu sync.Mutex
	enc := json.NewEncoder(f)

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rec := map[string]any{
			"ts":      time.Now().Format(time.RFC3339Nano),
			"method":  r.Method,
			"path":    r.URL.Path,
			"query":   r.URL.RawQuery,
			"headers": r.Header,
			"body":    string(body),
		}
		mu.Lock()
		_ = enc.Encode(rec)
		_ = f.Sync()
		mu.Unlock()
		log.Printf("%s %s %d bytes", r.Method, r.URL.Path, len(body))
		w.WriteHeader(http.StatusOK)
	})
	log.Printf("receiver listening on %s -> %s", *addr, *out)
	log.Fatal(http.ListenAndServe(*addr, nil))
}
