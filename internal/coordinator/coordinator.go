// Package coordinator implements the Coordinator gateway: round-robin
// create workflow across healthy Conductor groups, sticky workflow
// queries via a workflowId -> group mapping, metadata fan-out to every
// group, idempotency-key de-duplication on create, cross-group
// search/metadata fan-out merge with partial-result headers, and
// (MVP-4) a shared MariaDB store for multiple replicas, drain states,
// API-key auth with a separate admin key, and unknown-outcome
// quarantine for keyed creates.
package coordinator

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type Group struct {
	Name    string `json:"name"`
	BaseURL string `json:"baseURL"` // e.g. http://127.0.0.1:8081 (no trailing /api)
}

type Config struct {
	Listen string `json:"listen"`
	// StoreType: "json" (default, single-process local dev, StateFile)
	// or "mariadb" (shared by replicas, MariaDSN).
	StoreType string `json:"storeType"`
	StateFile string `json:"stateFile"`
	// MariaDSN is a go-sql-driver/mysql DSN for the coordinator
	// database. Prefer the COORDINATOR_MARIADB_DSN environment
	// variable so the password stays out of config files.
	MariaDSN string `json:"mariadbDSN"`
	// FanoutTimeoutMs bounds each cross-group fan-out (search, metadata
	// list, unknown-id lookup). Zero means the 3000ms default.
	FanoutTimeoutMs int `json:"fanoutTimeoutMs"`
	// CreateTimeoutMs bounds one upstream create call. A timeout is an
	// unknown outcome for keyed creates (quarantine). Default 30000.
	CreateTimeoutMs int `json:"createTimeoutMs"`
	// IdemLockTimeoutSec bounds waiting for another replica creating
	// with the same Idempotency-Key. Default 15.
	IdemLockTimeoutSec int `json:"idemLockTimeoutSec"`
	// RouteTTL / IdemTTL: mapping lifetimes. Days are the production
	// knobs (defaults 90 / 7); the Seconds variants override for tests.
	RouteTTLDays    int `json:"routeTTLDays"`
	IdemTTLDays     int `json:"idemTTLDays"`
	RouteTTLSeconds int `json:"routeTTLSeconds"`
	IdemTTLSeconds  int `json:"idemTTLSeconds"`
	// CleanupIntervalSec: background expiry cleanup period.
	// Default 3600; negative disables the background job (the admin
	// endpoint can still trigger it).
	CleanupIntervalSec int `json:"cleanupIntervalSec"`
	// APIKeys: accepted X-API-Key values for /api/*. Empty disables
	// API auth (local dev only). Multiple keys allow rotation.
	APIKeys []string `json:"apiKeys"`
	// AdminAPIKeys: accepted X-API-Key values for /admin/*. Empty
	// disables the admin API entirely (403). An API key is not an
	// admin key unless also listed here.
	AdminAPIKeys []string `json:"adminAPIKeys"`
	Groups       []Group  `json:"groups"`
}

const (
	defaultFanoutTimeoutMs = 3000
	defaultCreateTimeoutMs = 30000
)

func (c *Config) Validate() error {
	if c.Listen == "" {
		return fmt.Errorf("listen is required")
	}
	if c.StoreType == "" {
		c.StoreType = "json"
	}
	switch c.StoreType {
	case "json":
		if c.StateFile == "" {
			return fmt.Errorf("stateFile is required for json store")
		}
	case "mariadb":
		if dsn := os.Getenv("COORDINATOR_MARIADB_DSN"); dsn != "" {
			c.MariaDSN = dsn
		}
		if c.MariaDSN == "" {
			return fmt.Errorf("mariadbDSN or COORDINATOR_MARIADB_DSN is required for mariadb store")
		}
	default:
		return fmt.Errorf("unknown storeType %q", c.StoreType)
	}
	if len(c.Groups) == 0 {
		return fmt.Errorf("at least one group is required")
	}
	if c.FanoutTimeoutMs < 0 || c.CreateTimeoutMs < 0 {
		return fmt.Errorf("timeouts must be >= 0")
	}
	if c.FanoutTimeoutMs == 0 {
		c.FanoutTimeoutMs = defaultFanoutTimeoutMs
	}
	if c.CreateTimeoutMs == 0 {
		c.CreateTimeoutMs = defaultCreateTimeoutMs
	}
	if c.IdemLockTimeoutSec <= 0 {
		c.IdemLockTimeoutSec = 15
	}
	if c.CleanupIntervalSec == 0 {
		c.CleanupIntervalSec = 3600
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

func (c *Config) routeTTL() time.Duration {
	if c.RouteTTLSeconds > 0 {
		return time.Duration(c.RouteTTLSeconds) * time.Second
	}
	if c.RouteTTLDays > 0 {
		return time.Duration(c.RouteTTLDays) * 24 * time.Hour
	}
	return 90 * 24 * time.Hour
}

func (c *Config) idemTTL() time.Duration {
	if c.IdemTTLSeconds > 0 {
		return time.Duration(c.IdemTTLSeconds) * time.Second
	}
	if c.IdemTTLDays > 0 {
		return time.Duration(c.IdemTTLDays) * 24 * time.Hour
	}
	return 7 * 24 * time.Hour
}

// OpenStore builds the configured store implementation.
func (c *Config) OpenStore() (Store, error) {
	if c.StoreType == "mariadb" {
		return OpenMariaStore(c.MariaDSN, c.routeTTL(), c.idemTTL(),
			time.Duration(c.IdemLockTimeoutSec)*time.Second)
	}
	return OpenJSONStore(c.StateFile, c.routeTTL(), c.idemTTL())
}

type Coordinator struct {
	cfg    Config
	store  Store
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

func New(cfg Config, store Store) *Coordinator {
	c := &Coordinator{
		cfg:         cfg,
		store:       store,
		client:      &http.Client{Timeout: 30 * time.Second},
		healthCache: map[string]healthEntry{},
	}
	// Random round-robin starting offset per replica (MVP-4 spec
	// 3.3): zero coordination, near-uniform in aggregate. Without it
	// every replica would start at group[0] and skew the split.
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		c.rr.Store(binary.BigEndian.Uint64(b[:]))
	}
	return c
}

func (c *Coordinator) Handler() http.Handler {
	mux := http.NewServeMux()
	// /health is exempt from API-key auth so load balancers can probe
	// it; it reveals only per-group up/down. Put it behind network
	// policy if that is too much.
	mux.HandleFunc("GET /health", c.handleHealth)
	mux.Handle("POST /api/metadata/taskdefs", c.apiAuth(http.HandlerFunc(c.handleMetadata)))
	mux.Handle("POST /api/metadata/workflow", c.apiAuth(http.HandlerFunc(c.handleMetadata)))
	// PUT is Conductor's metadata update; POST workflow def is
	// create-only (500 when the version already exists), so syncing
	// a changed definition to existing groups goes through PUT.
	mux.Handle("PUT /api/metadata/taskdefs", c.apiAuth(http.HandlerFunc(c.handleMetadata)))
	mux.Handle("PUT /api/metadata/workflow", c.apiAuth(http.HandlerFunc(c.handleMetadata)))
	mux.Handle("GET /api/metadata/taskdefs", c.apiAuth(http.HandlerFunc(c.handleMetadataList)))
	mux.Handle("GET /api/metadata/workflow", c.apiAuth(http.HandlerFunc(c.handleMetadataList)))
	mux.Handle("POST /api/workflow/{name}", c.apiAuth(http.HandlerFunc(c.handleCreate)))
	// Concrete search route must win over /api/workflow/{id}, which would
	// otherwise treat "search" as a workflowId.
	mux.Handle("GET /api/workflow/search", c.apiAuth(http.HandlerFunc(c.handleSearch)))
	mux.Handle("GET /api/workflow/{id}", c.apiAuth(http.HandlerFunc(c.handleGet)))
	mux.Handle("GET /admin/groups", c.adminAuth(http.HandlerFunc(c.handleAdminGroups)))
	mux.Handle("PUT /admin/groups/{name}/state", c.adminAuth(http.HandlerFunc(c.handleAdminSetState)))
	mux.Handle("POST /admin/cleanup", c.adminAuth(http.HandlerFunc(c.handleAdminCleanup)))
	return mux
}

// --- auth --------------------------------------------------------------

func keyMatches(provided string, keys []string) bool {
	if provided == "" {
		return false
	}
	ok := false
	for _, k := range keys {
		if subtle.ConstantTimeCompare([]byte(provided), []byte(k)) == 1 {
			ok = true
		}
	}
	return ok
}

// apiAuth requires X-API-Key when apiKeys are configured. Admin keys
// also pass (an operator key is a superset); a plain API key does not
// pass adminAuth.
func (c *Coordinator) apiAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(c.cfg.APIKeys) == 0 && len(c.cfg.AdminAPIKeys) == 0 {
			next.ServeHTTP(w, r) // auth disabled (local dev)
			return
		}
		key := r.Header.Get("X-API-Key")
		if keyMatches(key, c.cfg.APIKeys) || keyMatches(key, c.cfg.AdminAPIKeys) {
			next.ServeHTTP(w, r)
			return
		}
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "missing or invalid X-API-Key"})
	})
}

func (c *Coordinator) adminAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(c.cfg.AdminAPIKeys) == 0 {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "admin API disabled (no adminAPIKeys configured)"})
			return
		}
		key := r.Header.Get("X-API-Key")
		if keyMatches(key, c.cfg.AdminAPIKeys) {
			next.ServeHTTP(w, r)
			return
		}
		if keyMatches(key, c.cfg.APIKeys) {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "admin key required"})
			return
		}
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "missing or invalid X-API-Key"})
	})
}

// --- admin -------------------------------------------------------------

func (c *Coordinator) handleAdminGroups(w http.ResponseWriter, r *http.Request) {
	states, err := c.store.GroupStates(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	groups := make([]map[string]any, 0, len(c.cfg.Groups))
	for _, g := range c.cfg.Groups {
		state := states[g.Name]
		if state == "" {
			state = GroupActive
		}
		groups = append(groups, map[string]any{
			"name": g.Name, "baseURL": g.BaseURL, "state": state, "healthy": c.healthy(g),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"groups": groups})
}

func (c *Coordinator) handleAdminSetState(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	// A group not yet in this replica's config may be pre-registered
	// (expansion: set group-c draining before any Coordinator learns
	// about it, so it cannot receive creates before metadata replay).
	if name == "" || len(name) > 64 {
		http.Error(w, "invalid group name", http.StatusBadRequest)
		return
	}
	var req struct {
		State string `json:"state"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch req.State {
	case GroupActive, GroupDraining, GroupDisabled:
	default:
		http.Error(w, "state must be active|draining|disabled", http.StatusBadRequest)
		return
	}
	if err := c.store.SetGroupState(r.Context(), name, req.State); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	log.Printf("admin: group %s state=%s", name, req.State)
	writeJSON(w, http.StatusOK, map[string]any{"name": name, "state": req.State})
}

func (c *Coordinator) handleAdminCleanup(w http.ResponseWriter, r *http.Request) {
	routes, idem, err := c.store.Cleanup(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	log.Printf("cleanup: routes=%d idem=%d", routes, idem)
	writeJSON(w, http.StatusOK, map[string]any{"routesDeleted": routes, "idemDeleted": idem})
}

// StartCleanup runs the background expiry job until ctx ends. Every
// replica runs it; the MariaDB store's advisory lock elects one.
func (c *Coordinator) StartCleanup(ctx context.Context) {
	if c.cfg.CleanupIntervalSec < 0 {
		return
	}
	interval := time.Duration(c.cfg.CleanupIntervalSec) * time.Second
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				rctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
				routes, idem, err := c.store.Cleanup(rctx)
				cancel()
				if err != nil {
					log.Printf("cleanup error: %v", err)
				} else if routes+idem > 0 {
					log.Printf("cleanup: routes=%d idem=%d", routes, idem)
				}
			}
		}
	}()
}

// --- routing -----------------------------------------------------------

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

// groupState resolves a group's drain state (absent = active).
func (c *Coordinator) groupStates(ctx context.Context) (map[string]string, error) {
	return c.store.GroupStates(ctx)
}

func stateOf(states map[string]string, name string) string {
	if s := states[name]; s != "" {
		return s
	}
	return GroupActive
}

// nextGroup picks the next active+healthy group in round-robin order.
// The counter advances once per create so eligible groups share load
// evenly; draining/disabled/unhealthy groups are skipped.
func (c *Coordinator) nextGroup(ctx context.Context) (Group, bool, error) {
	states, err := c.groupStates(ctx)
	if err != nil {
		return Group{}, false, err
	}
	n := len(c.cfg.Groups)
	start := int((c.rr.Add(1) - 1) % uint64(n))
	for i := 0; i < n; i++ {
		g := c.cfg.Groups[(start+i)%n]
		if stateOf(states, g.Name) != GroupActive {
			continue
		}
		if c.healthy(g) {
			return g, true, nil
		}
	}
	return Group{}, false, nil
}

func (c *Coordinator) handleHealth(w http.ResponseWriter, r *http.Request) {
	states, _ := c.groupStates(r.Context())
	groups := map[string]any{}
	allOK := true
	for _, g := range c.cfg.Groups {
		ok := c.healthy(g)
		groups[g.Name] = map[string]any{"healthy": ok, "state": stateOf(states, g.Name)}
		// A draining/disabled group being down must not fail the
		// replica's health; only active groups count.
		if stateOf(states, g.Name) == GroupActive && !ok {
			allOK = false
		}
	}
	status := http.StatusOK
	if !allOK {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, map[string]any{"healthy": allOK, "groups": groups})
}

// handleMetadata fans a metadata registration/update out to every
// non-disabled group so any group can run any workflow type
// (draining groups included: they must stay in sync to come back).
// All targeted groups must accept it. Note Conductor's POST workflow
// def is create-only; use PUT to sync an existing definition, and
// register directly on a brand-new group during expansion replay.
func (c *Coordinator) handleMetadata(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	states, err := c.groupStates(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	var failures, skipped []string
	for _, g := range c.cfg.Groups {
		if stateOf(states, g.Name) == GroupDisabled {
			skipped = append(skipped, g.Name)
			continue
		}
		status, respBody, err := c.forward(g, r.Method, r.URL.RequestURI(), body, r.Header)
		if err != nil || status >= 300 {
			failures = append(failures, fmt.Sprintf("%s: status=%d err=%v body=%s", g.Name, status, err, respBody))
		}
	}
	if len(skipped) > 0 {
		w.Header().Set("X-Skipped-Disabled-Groups", strings.Join(skipped, ","))
	}
	if len(failures) > 0 {
		writeJSON(w, http.StatusBadGateway, map[string]any{"errors": failures})
		return
	}
	w.WriteHeader(http.StatusOK)
}

// --- create ------------------------------------------------------------

// createOutcome is what one upstream create attempt established.
type createOutcome int

const (
	outcomeCreated  createOutcome = iota // 2xx with workflowId
	outcomeRejected                      // definite no-create (upstream 4xx, or request never sent)
	outcomeUnknown                       // may have been created (timeout/reset after send, upstream 5xx)
)

type createResult struct {
	outcome createOutcome
	group   Group
	wfID    string
	status  int
	body    []byte
	err     error
}

// forwardCreate makes one upstream create attempt and classifies it.
// The distinction matters only for keyed creates: rejected may be
// retried, unknown must quarantine the key instead of risking a
// duplicate workflow.
func (c *Coordinator) forwardCreate(ctx context.Context, g Group, path string, body []byte, headers http.Header) createResult {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(c.cfg.CreateTimeoutMs)*time.Millisecond)
	defer cancel()
	status, respBody, err := c.forwardCtx(ctx, g, http.MethodPost, path, body, headers)
	if err != nil {
		if definitelyNotSent(err) {
			return createResult{outcome: outcomeRejected, group: g, err: err}
		}
		return createResult{outcome: outcomeUnknown, group: g, err: err}
	}
	switch {
	case status < 300:
		wfID := strings.Trim(strings.TrimSpace(string(respBody)), `"`)
		if wfID == "" {
			return createResult{outcome: outcomeUnknown, group: g, status: status, body: respBody,
				err: fmt.Errorf("upstream %d with empty workflowId", status)}
		}
		return createResult{outcome: outcomeCreated, group: g, wfID: wfID, status: status, body: respBody}
	case status < 500:
		return createResult{outcome: outcomeRejected, group: g, status: status, body: respBody}
	default:
		// Upstream 5xx: Conductor may have persisted the workflow
		// before failing. Treat as unknown.
		return createResult{outcome: outcomeUnknown, group: g, status: status, body: respBody,
			err: fmt.Errorf("upstream status %d", status)}
	}
}

// definitelyNotSent reports whether the request provably never reached
// the upstream (dial/DNS failure). Timeouts, resets and EOF after
// sending are ambiguous and return false.
func definitelyNotSent(err error) bool {
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}

// requestDigest binds an idempotency key to the exact request: same
// key with a different workflow name or body bytes is a client bug
// and is rejected 409 instead of silently replaying the first create.
// (Byte-identical body required; semantically equal JSON with
// different whitespace counts as different.)
func requestDigest(name string, body []byte) string {
	h := sha256.New()
	h.Write([]byte(name))
	h.Write([]byte{0})
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

func (c *Coordinator) handleCreate(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	name := r.PathValue("name")
	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" {
		c.createUnkeyed(w, r, body)
		return
	}
	if len(idemKey) > 191 {
		http.Error(w, "Idempotency-Key too long (max 191)", http.StatusBadRequest)
		return
	}
	digest := requestDigest(name, body)
	err = c.store.WithIdemLock(r.Context(), idemKey, func(tx IdemTx) error {
		rec, found, err := tx.Lookup(r.Context(), idemKey)
		if err != nil {
			http.Error(w, "idempotency lookup: "+err.Error(), http.StatusInternalServerError)
			return nil
		}
		if found {
			// Legacy records (pre-MVP-4 JSON) have no digest; replay
			// them under the semantics they were created with.
			if rec.Digest != "" && rec.Digest != digest {
				writeJSON(w, http.StatusConflict, map[string]any{
					"error": "Idempotency-Key already used with a different request",
				})
				return nil
			}
			if rec.State == IdemUnknown {
				w.Header().Set("X-Idempotency-State", IdemUnknown)
				writeJSON(w, http.StatusConflict, map[string]any{
					"error": "previous create with this Idempotency-Key has unknown outcome; " +
						"not retrying automatically, reconcile via correlationId search or use a new key",
				})
				return nil
			}
			w.Header().Set("X-Conductor-Group", rec.Group)
			w.Header().Set("X-Idempotent-Replay", "true")
			fmt.Fprint(w, rec.WorkflowID)
			return nil
		}

		g, ok, err := c.nextGroup(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return nil
		}
		if !ok {
			http.Error(w, "no healthy active conductor group", http.StatusServiceUnavailable)
			return nil
		}
		res := c.forwardCreate(r.Context(), g, r.URL.RequestURI(), body, r.Header)
		switch res.outcome {
		case outcomeCreated:
			if err := tx.RecordCreated(r.Context(), idemKey, digest, res.wfID, g.Name); err != nil {
				// The workflow exists; losing the mapping would break
				// sticky queries, so surface it loudly. Unknown-id
				// fan-out backfill can still heal the route.
				log.Printf("ERROR record mapping workflow=%s group=%s: %v", res.wfID, g.Name, err)
				http.Error(w, "workflow created but mapping persistence failed: "+res.wfID, http.StatusInternalServerError)
				return nil
			}
			log.Printf("create workflow=%s group=%s", res.wfID, g.Name)
			w.Header().Set("X-Conductor-Group", g.Name)
			fmt.Fprint(w, res.wfID)
		case outcomeRejected:
			// No record written: the client may retry the same key.
			w.Header().Set("X-Conductor-Group", g.Name)
			if res.err != nil {
				http.Error(w, res.err.Error(), http.StatusBadGateway)
			} else {
				w.WriteHeader(res.status)
				w.Write(res.body)
			}
		case outcomeUnknown:
			if err := tx.RecordUnknown(r.Context(), idemKey, digest); err != nil {
				log.Printf("ERROR record unknown-outcome key=%s group=%s: %v", idemKey, g.Name, err)
			}
			log.Printf("create unknown outcome group=%s err=%v (key quarantined)", g.Name, res.err)
			w.Header().Set("X-Conductor-Group", g.Name)
			w.Header().Set("X-Idempotency-State", IdemUnknown)
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"error": fmt.Sprintf("create outcome unknown (%v); Idempotency-Key quarantined, "+
					"resending it returns 409 instead of creating a duplicate", res.err),
			})
		}
		return nil
	})
	if errors.Is(err, ErrIdemLockTimeout) {
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusConflict, map[string]any{
			"error": "another request with this Idempotency-Key is still creating; retry",
		})
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (c *Coordinator) createUnkeyed(w http.ResponseWriter, r *http.Request, body []byte) {
	g, ok, err := c.nextGroup(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		http.Error(w, "no healthy active conductor group", http.StatusServiceUnavailable)
		return
	}
	res := c.forwardCreate(r.Context(), g, r.URL.RequestURI(), body, r.Header)
	switch res.outcome {
	case outcomeCreated:
		if err := c.store.RecordRoute(r.Context(), res.wfID, g.Name); err != nil {
			log.Printf("ERROR record mapping workflow=%s group=%s: %v", res.wfID, g.Name, err)
			http.Error(w, "workflow created but mapping persistence failed: "+res.wfID, http.StatusInternalServerError)
			return
		}
		log.Printf("create workflow=%s group=%s", res.wfID, g.Name)
		w.Header().Set("X-Conductor-Group", g.Name)
		fmt.Fprint(w, res.wfID)
	case outcomeRejected:
		w.Header().Set("X-Conductor-Group", g.Name)
		if res.err != nil {
			http.Error(w, res.err.Error(), http.StatusBadGateway)
		} else {
			w.WriteHeader(res.status)
			w.Write(res.body)
		}
	default: // unknown, but no key to quarantine: client retry may duplicate
		w.Header().Set("X-Conductor-Group", g.Name)
		http.Error(w, fmt.Sprintf("create outcome unknown (%v); without an Idempotency-Key a retry may create a duplicate", res.err),
			http.StatusBadGateway)
	}
}

// handleGet routes a workflow query straight to the group that created
// it. A disabled (decommissioned) group answers 410 Gone (spec D4).
func (c *Coordinator) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	groupName, ok, err := c.store.GroupOf(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		// No mapping (e.g. created directly on a group, or route
		// expired and was cleaned): fan out, backfill on hit.
		c.lookupWorkflow(w, r, id)
		return
	}
	states, err := c.groupStates(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if stateOf(states, groupName) == GroupDisabled {
		w.Header().Set("X-Conductor-Group", groupName)
		writeJSON(w, http.StatusGone, map[string]any{
			"error": "workflow belongs to disabled group " + groupName,
		})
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
// string; only end-to-end headers the upstream needs are forwarded
// (X-API-Key deliberately stays at the Coordinator).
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
