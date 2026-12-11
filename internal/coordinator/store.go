package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Group states (MVP-4 drain). Stored in the shared store so every
// Coordinator replica sees the same state.
const (
	GroupActive   = "active"
	GroupDraining = "draining" // no new workflows; queries/search/metadata still served
	GroupDisabled = "disabled" // decommissioned; its workflows answer 410 Gone
)

// Idempotency record states. "unknown" is a quarantine marker: the
// create request may have reached Conductor but the outcome was never
// observed (timeout/reset after sending, upstream 5xx). Retrying the
// same key must not create a second workflow, so it answers 409 until
// an operator reconciles (e.g. via correlationId search) or the record
// expires.
const (
	IdemCreated = "created"
	IdemUnknown = "unknown"
)

// ErrIdemLockTimeout: another request with the same Idempotency-Key is
// still creating; caller should retry shortly (409 + Retry-After).
var ErrIdemLockTimeout = errors.New("idempotency lock timeout")

type IdemRecord struct {
	Digest     string `json:"digest"`
	WorkflowID string `json:"workflowId,omitempty"`
	Group      string `json:"group,omitempty"`
	State      string `json:"state"`               // IdemCreated | IdemUnknown
	ExpiresAt  int64  `json:"expiresAt,omitempty"` // unix seconds, JSON store only
}

// IdemTx is the view of the store available while holding the
// per-key idempotency lock. Lookup -> create upstream -> record must
// all happen inside WithIdemLock, otherwise two replicas racing the
// same key can both create a workflow.
type IdemTx interface {
	// Lookup returns the unexpired record for key, if any. An expired
	// record is treated as absent (the key may be reused).
	Lookup(ctx context.Context, key string) (IdemRecord, bool, error)
	// RecordCreated persists workflow route + idempotency record
	// atomically (one transaction on MariaDB).
	RecordCreated(ctx context.Context, key, digest, workflowID, group string) error
	// RecordUnknown writes the quarantine marker for key.
	RecordUnknown(ctx context.Context, key, digest string) error
}

// Store is the Coordinator's shared state: workflow routes,
// idempotency records and group drain states. Two implementations:
// JSON file (single-process local development) and MariaDB (shared by
// Coordinator replicas; see mariadb.go).
type Store interface {
	GroupOf(ctx context.Context, workflowID string) (string, bool, error)
	// RecordRoute upserts a workflowId -> group route (create without
	// idempotency key, and unknown-id lookup backfill).
	RecordRoute(ctx context.Context, workflowID, group string) error
	// WithIdemLock runs fn while holding the lock for key. MariaDB:
	// GET_LOCK advisory lock; JSON: process mutex (serializes all
	// keyed creates, fine for a single local process).
	WithIdemLock(ctx context.Context, key string, fn func(IdemTx) error) error
	// GroupStates returns explicitly set states; groups absent from
	// the map are active.
	GroupStates(ctx context.Context) (map[string]string, error)
	SetGroupState(ctx context.Context, name, state string) error
	// Cleanup deletes expired route/idempotency rows. Safe to call
	// from every replica: MariaDB implementation takes an advisory
	// lock and skips if another replica is already cleaning.
	Cleanup(ctx context.Context) (routes, idem int64, err error)
	Close() error
}

type ttlConfig struct {
	route time.Duration
	idem  time.Duration
}

// --- JSON store (local development, single process) -------------------

type jsonStore struct {
	mu sync.Mutex
	// idemMu serializes keyed creates. It must be separate from mu:
	// the create path reads group states (mu) while holding the
	// idempotency lock, so sharing one mutex self-deadlocks.
	idemMu sync.Mutex
	path   string
	ttl    ttlConfig

	Workflows   map[string]string     `json:"workflows"` // workflowId -> group
	RouteExpiry map[string]int64      `json:"routeExpiry,omitempty"`
	IdemRecords map[string]IdemRecord `json:"idemRecords,omitempty"`
	GroupState  map[string]string     `json:"groupStates,omitempty"`
	// Legacy MVP-1/2 field, migrated into IdemRecords on open.
	IdemKeys map[string]string `json:"idemKeys,omitempty"`
}

func OpenJSONStore(path string, routeTTL, idemTTL time.Duration) (Store, error) {
	s := &jsonStore{
		path:        path,
		ttl:         ttlConfig{route: routeTTL, idem: idemTTL},
		Workflows:   map[string]string{},
		RouteExpiry: map[string]int64{},
		IdemRecords: map[string]IdemRecord{},
		GroupState:  map[string]string{},
	}
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, s); err != nil {
		return nil, fmt.Errorf("parse state file %s: %w", path, err)
	}
	if s.Workflows == nil {
		s.Workflows = map[string]string{}
	}
	if s.RouteExpiry == nil {
		s.RouteExpiry = map[string]int64{}
	}
	if s.IdemRecords == nil {
		s.IdemRecords = map[string]IdemRecord{}
	}
	if s.GroupState == nil {
		s.GroupState = map[string]string{}
	}
	// Migrate legacy key -> workflowId entries. They carry no digest,
	// so a replay with any body returns the original workflow (the
	// MVP-1 semantics those records were created under).
	for k, wf := range s.IdemKeys {
		if _, ok := s.IdemRecords[k]; !ok {
			s.IdemRecords[k] = IdemRecord{WorkflowID: wf, Group: s.Workflows[wf], State: IdemCreated}
		}
	}
	s.IdemKeys = nil
	return s, nil
}

func (s *jsonStore) saveLocked() error {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *jsonStore) GroupOf(_ context.Context, workflowID string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.Workflows[workflowID]
	return g, ok, nil
}

func (s *jsonStore) RecordRoute(_ context.Context, workflowID, group string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordRouteLocked(workflowID, group)
	return s.saveLocked()
}

func (s *jsonStore) recordRouteLocked(workflowID, group string) {
	s.Workflows[workflowID] = group
	if s.ttl.route > 0 {
		s.RouteExpiry[workflowID] = time.Now().Add(s.ttl.route).Unix()
	}
}

func (s *jsonStore) WithIdemLock(_ context.Context, _ string, fn func(IdemTx) error) error {
	// Single process: one mutex for all keys. Keyed creates serialize
	// (including the upstream call); acceptable for local development,
	// the MariaDB store locks per key. Uses idemMu, not mu -- fn
	// reads group states via GroupStates (mu) during group selection.
	s.idemMu.Lock()
	defer s.idemMu.Unlock()
	return fn(jsonTx{s})
}

type jsonTx struct{ s *jsonStore }

func (t jsonTx) Lookup(_ context.Context, key string) (IdemRecord, bool, error) {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	rec, ok := t.s.IdemRecords[key]
	if !ok {
		return IdemRecord{}, false, nil
	}
	if rec.ExpiresAt > 0 && time.Now().Unix() > rec.ExpiresAt {
		return IdemRecord{}, false, nil // expired: key reusable
	}
	return rec, true, nil
}

func (t jsonTx) RecordCreated(_ context.Context, key, digest, workflowID, group string) error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	t.s.recordRouteLocked(workflowID, group)
	rec := IdemRecord{Digest: digest, WorkflowID: workflowID, Group: group, State: IdemCreated}
	if t.s.ttl.idem > 0 {
		rec.ExpiresAt = time.Now().Add(t.s.ttl.idem).Unix()
	}
	t.s.IdemRecords[key] = rec
	return t.s.saveLocked()
}

func (t jsonTx) RecordUnknown(_ context.Context, key, digest string) error {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	rec := IdemRecord{Digest: digest, State: IdemUnknown}
	if t.s.ttl.idem > 0 {
		rec.ExpiresAt = time.Now().Add(t.s.ttl.idem).Unix()
	}
	t.s.IdemRecords[key] = rec
	return t.s.saveLocked()
}

func (s *jsonStore) GroupStates(_ context.Context) (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.GroupState))
	for k, v := range s.GroupState {
		out[k] = v
	}
	return out, nil
}

func (s *jsonStore) SetGroupState(_ context.Context, name, state string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.GroupState[name] = state
	return s.saveLocked()
}

func (s *jsonStore) Cleanup(_ context.Context) (int64, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().Unix()
	var routes, idem int64
	for id, exp := range s.RouteExpiry {
		if exp > 0 && now > exp {
			delete(s.Workflows, id)
			delete(s.RouteExpiry, id)
			routes++
		}
	}
	for k, rec := range s.IdemRecords {
		if rec.ExpiresAt > 0 && now > rec.ExpiresAt {
			delete(s.IdemRecords, k)
			idem++
		}
	}
	if routes+idem > 0 {
		if err := s.saveLocked(); err != nil {
			return routes, idem, err
		}
	}
	return routes, idem, nil
}

func (s *jsonStore) Close() error { return nil }
