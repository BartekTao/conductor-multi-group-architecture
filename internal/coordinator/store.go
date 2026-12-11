package coordinator

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// Store persists workflowId -> group and idempotencyKey -> workflowId
// mappings in a JSON file. MVP-1 keeps this deliberately simple: a single
// Coordinator process owns the file. A shared store (e.g. MariaDB) is
// needed before running multiple Coordinator replicas.
type Store struct {
	mu        sync.Mutex
	path      string
	Workflows map[string]string `json:"workflows"` // workflowId -> group name
	IdemKeys  map[string]string `json:"idemKeys"`  // idempotency key -> workflowId
}

func OpenStore(path string) (*Store, error) {
	s := &Store{path: path, Workflows: map[string]string{}, IdemKeys: map[string]string{}}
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
	if s.IdemKeys == nil {
		s.IdemKeys = map[string]string{}
	}
	return s, nil
}

func (s *Store) saveLocked() error {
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

// Record stores a newly created workflow and, when present, its
// idempotency key.
func (s *Store) Record(workflowID, group, idemKey string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Workflows[workflowID] = group
	if idemKey != "" {
		s.IdemKeys[idemKey] = workflowID
	}
	return s.saveLocked()
}

func (s *Store) GroupOf(workflowID string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	g, ok := s.Workflows[workflowID]
	return g, ok
}

func (s *Store) WorkflowOf(idemKey string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := s.IdemKeys[idemKey]
	return id, ok
}
