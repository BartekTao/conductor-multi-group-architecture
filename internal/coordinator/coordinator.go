// Package coordinator implements the Coordinator gateway: round-robin
// create workflow across healthy Conductor groups, sticky workflow
// queries via a persisted workflowId -> group mapping, metadata fan-out
// to every group, idempotency-key de-duplication on create, and (MVP-2)
// cross-group search/metadata fan-out merge with partial-result headers
// plus unknown-workflowId lookup with mapping backfill.
package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Group struct {
	Name    string `json:"name"`
	BaseURL string `json:"baseURL"` // e.g. http://127.0.0.1:8081 (no trailing /api)
}

type Config struct {
	Listen string `json:"listen"`
	// StateFile persists the workflowId -> group mapping.
	StateFile string `json:"stateFile"`
	// FanoutTimeoutMs bounds each cross-group fan-out (search, metadata
	// list, unknown-id lookup). Zero means the 3000ms default.
	FanoutTimeoutMs int     `json:"fanoutTimeoutMs"`
	Groups          []Group `json:"groups"`
}

const defaultFanoutTimeoutMs = 3000

func (c *Config) Validate() error {
	if c.Listen == "" {
		return fmt.Errorf("listen is required")
	}
	if c.StateFile == "" {
		return fmt.Errorf("stateFile is required")
	}
	if len(c.Groups) == 0 {
		return fmt.Errorf("at least one group is required")
	}
	if c.FanoutTimeoutMs < 0 {
		return fmt.Errorf("fanoutTimeoutMs must be >= 0")
	}
	if c.FanoutTimeoutMs == 0 {
		c.FanoutTimeoutMs = defaultFanoutTimeoutMs
	}
	seen := map[string]bool{}
	for i := range c.Groups {
		g := &c.Groups[i]
		g.BaseURL = strings.TrimRight(g.BaseURL, "/")
		if g.Name == "" || g.BaseURL == "" {
			return fmt.Errorf("group %d: name and baseURL are required", i)
		}
		if seen[g.Name] {
			return fmt.Errorf("duplicate group name %q", g.Name)
		}
		seen[g.Name] = true
	}
	return nil
}

type Coordinator struct {
	cfg    Config
	store  *Store
	client *http.Client
	rr     atomic.Uint64

	healthMu    sync.Mutex
	healthCache map[string]healthEntry
}

type healthEntry struct {
	ok bool
	at time.Time
}

const healthTTL = 2 * time.Second

func New(cfg Config, store *Store) *Coordinator {
	return &Coordinator{
		cfg:         cfg,
		store:       store,
		client:      &http.Client{Timeout: 30 * time.Second},
		healthCache: map[string]healthEntry{},
	}
}

func (c *Coordinator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", c.handleHealth)
	mux.HandleFunc("POST /api/metadata/taskdefs", c.handleMetadata)
	mux.HandleFunc("POST /api/metadata/workflow", c.handleMetadata)
	mux.HandleFunc("GET /api/metadata/taskdefs", c.handleMetadataList)
	mux.HandleFunc("GET /api/metadata/workflow", c.handleMetadataList)
	mux.HandleFunc("POST /api/workflow/{name}", c.handleCreate)
	// Concrete search route must win over /api/workflow/{id}, which would
	// otherwise treat "search" as a workflowId.
	mux.HandleFunc("GET /api/workflow/search", c.handleSearch)
	mux.HandleFunc("GET /api/workflow/{id}", c.handleGet)
	return mux
}

func (c *Coordinator) groupByName(name string) (Group, bool) {
	for _, g := range c.cfg.Groups {
		if g.Name == name {
			return g, true
		}
	}
	return Group{}, false
}

func (c *Coordinator) healthy(g Group) bool {
	c.healthMu.Lock()
	if e, ok := c.healthCache[g.Name]; ok && time.Since(e.at) < healthTTL {
		c.healthMu.Unlock()
		return e.ok
	}
	c.healthMu.Unlock()

	ok := false
	resp, err := c.client.Get(g.BaseURL + "/health")
	if err == nil {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		ok = resp.StatusCode == http.StatusOK
	}

	c.healthMu.Lock()
	c.healthCache[g.Name] = healthEntry{ok: ok, at: time.Now()}
	c.healthMu.Unlock()
	return ok
}

// nextGroup picks the next healthy group in round-robin order. The counter
// advances once per create so healthy groups share load evenly; unhealthy
// groups are skipped without disturbing the rotation of the rest.
func (c *Coordinator) nextGroup() (Group, bool) {
	n := len(c.cfg.Groups)
	start := int(c.rr.Add(1) - 1)
	for i := 0; i < n; i++ {
		g := c.cfg.Groups[(start+i)%n]
		if c.healthy(g) {
			return g, true
		}
	}
	return Group{}, false
}

func (c *Coordinator) handleHealth(w http.ResponseWriter, r *http.Request) {
	groups := map[string]bool{}
	allOK := true
	for _, g := range c.cfg.Groups {
		groups[g.Name] = c.healthy(g)
		if !groups[g.Name] {
			allOK = false
		}
	}
	status := http.StatusOK
	if !allOK {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"healthy": allOK, "groups": groups})
}

// handleMetadata fans a metadata registration out to every group so any
// group can run any workflow type. All groups must accept it; a partial
// failure is reported, and re-registering is safe (upsert semantics).
func (c *Coordinator) handleMetadata(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var failures []string
	for _, g := range c.cfg.Groups {
		status, respBody, err := c.forward(g, http.MethodPost, r.URL.RequestURI(), body, r.Header)
		if err != nil || status >= 300 {
			failures = append(failures, fmt.Sprintf("%s: status=%d err=%v body=%s", g.Name, status, err, respBody))
		}
	}
	if len(failures) > 0 {
		writeJSON(w, http.StatusBadGateway, map[string]any{"errors": failures})
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (c *Coordinator) handleCreate(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey != "" {
		if wfID, ok := c.store.WorkflowOf(idemKey); ok {
			group, _ := c.store.GroupOf(wfID)
			w.Header().Set("X-Conductor-Group", group)
			w.Header().Set("X-Idempotent-Replay", "true")
			fmt.Fprint(w, wfID)
			return
		}
	}

	g, ok := c.nextGroup()
	if !ok {
		http.Error(w, "no healthy conductor group", http.StatusServiceUnavailable)
		return
	}
	status, respBody, err := c.forward(g, http.MethodPost, r.URL.RequestURI(), body, r.Header)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if status >= 300 {
		w.Header().Set("X-Conductor-Group", g.Name)
		w.WriteHeader(status)
		w.Write(respBody)
		return
	}
	wfID := strings.Trim(strings.TrimSpace(string(respBody)), `"`)
	if err := c.store.Record(wfID, g.Name, idemKey); err != nil {
		// The workflow exists; losing the mapping would break sticky
		// queries, so surface it loudly instead of pretending success.
		log.Printf("ERROR record mapping workflow=%s group=%s: %v", wfID, g.Name, err)
		http.Error(w, "workflow created but mapping persistence failed: "+wfID, http.StatusInternalServerError)
		return
	}
	log.Printf("create workflow=%s group=%s", wfID, g.Name)
	w.Header().Set("X-Conductor-Group", g.Name)
	fmt.Fprint(w, wfID)
}

// handleGet routes a workflow query straight to the group that created it.
func (c *Coordinator) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	groupName, ok := c.store.GroupOf(id)
	if !ok {
		// No mapping (e.g. created directly on a group, or state was
		// cleared): fan out, backfill on hit.
		c.lookupWorkflow(w, r, id)
		return
	}
	g, ok := c.groupByName(groupName)
	if !ok {
		http.Error(w, "mapped group not in config: "+groupName, http.StatusInternalServerError)
		return
	}
	status, respBody, err := c.forward(g, http.MethodGet, r.URL.RequestURI(), nil, r.Header)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.Header().Set("X-Conductor-Group", g.Name)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(respBody)
}

func (c *Coordinator) fanoutTimeout() time.Duration {
	if c.cfg.FanoutTimeoutMs <= 0 {
		return defaultFanoutTimeoutMs * time.Millisecond
	}
	return time.Duration(c.cfg.FanoutTimeoutMs) * time.Millisecond
}

func (c *Coordinator) forward(g Group, method, path string, body []byte, headers http.Header) (int, []byte, error) {
	return c.forwardCtx(context.Background(), g, method, path, body, headers)
}

// forwardCtx proxies one request to a group. path includes the query
// string; only end-to-end headers the upstream needs are forwarded.
func (c *Coordinator) forwardCtx(ctx context.Context, g Group, method, path string, body []byte, headers http.Header) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, g.BaseURL+path, reader)
	if err != nil {
		return 0, nil, err
	}
	for _, name := range []string{"Content-Type", "Accept", "Authorization"} {
		if v := headers.Get(name); v != "" {
			req.Header.Set(name, v)
		}
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	return resp.StatusCode, respBody, err
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
