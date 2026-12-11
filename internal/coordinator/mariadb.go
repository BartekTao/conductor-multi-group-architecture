package coordinator

// MariaDB store (MVP-4): workflow routes, idempotency records and
// group drain states in a dedicated `coordinator` database on the
// shared MariaDB instance, so Coordinator replicas are stateless.
// The database and its least-privilege account are created by init
// SQL (see deploy/mvp4/init/); tables are also created here with
// CREATE TABLE IF NOT EXISTS so a replica can start against an empty
// database the account owns.

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

const schemaDDL = `
CREATE TABLE IF NOT EXISTS workflow_route (
  workflow_id VARCHAR(64) PRIMARY KEY,
  group_name  VARCHAR(64) NOT NULL,
  created_at  DATETIME(3) NOT NULL,
  expires_at  DATETIME(3) NULL,
  KEY idx_expires (expires_at)
);
CREATE TABLE IF NOT EXISTS idempotency_key (
  idem_key    VARCHAR(191) PRIMARY KEY,
  digest      CHAR(64) NOT NULL DEFAULT '',
  state       VARCHAR(16) NOT NULL DEFAULT 'created',
  workflow_id VARCHAR(64) NULL,
  group_name  VARCHAR(64) NULL,
  created_at  DATETIME(3) NOT NULL,
  expires_at  DATETIME(3) NOT NULL,
  KEY idx_expires (expires_at)
);
CREATE TABLE IF NOT EXISTS group_state (
  group_name VARCHAR(64) PRIMARY KEY,
  state      VARCHAR(16) NOT NULL,
  updated_at DATETIME(3) NOT NULL
);`

type mariaStore struct {
	db          *sql.DB
	ttl         ttlConfig
	lockTimeout time.Duration
}

// OpenMariaStore connects with a go-sql-driver/mysql DSN, e.g.
// "coordinator:secret@tcp(127.0.0.1:3306)/coordinator?parseTime=true"
// or, in the VM test variant, "...@unix(/tmp/mvp4-sock/mysqld.sock)/...".
func OpenMariaStore(dsn string, routeTTL, idemTTL, lockTimeout time.Duration) (Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	// Keyed creates hold one connection for the advisory lock while
	// forwarding upstream; size the pool for that concurrency.
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(5 * time.Minute)
	s := &mariaStore{db: db, ttl: ttlConfig{route: routeTTL, idem: idemTTL}, lockTimeout: lockTimeout}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("mariadb store ping: %w", err)
	}
	for _, stmt := range splitDDL(schemaDDL) {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			db.Close()
			return nil, fmt.Errorf("mariadb store schema: %w", err)
		}
	}
	return s, nil
}

func splitDDL(ddl string) []string {
	var out []string
	cur := ""
	for _, r := range ddl {
		if r == ';' {
			if len(cur) > 0 {
				out = append(out, cur)
			}
			cur = ""
			continue
		}
		cur += string(r)
	}
	return out
}

func (s *mariaStore) Close() error { return s.db.Close() }

func (s *mariaStore) routeExpiry() any {
	if s.ttl.route <= 0 {
		return nil
	}
	return time.Now().Add(s.ttl.route)
}

func (s *mariaStore) GroupOf(ctx context.Context, workflowID string) (string, bool, error) {
	var group string
	err := s.db.QueryRowContext(ctx,
		"SELECT group_name FROM workflow_route WHERE workflow_id = ?", workflowID).Scan(&group)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return group, true, nil
}

func (s *mariaStore) RecordRoute(ctx context.Context, workflowID, group string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO workflow_route (workflow_id, group_name, created_at, expires_at)
		VALUES (?, ?, NOW(3), ?)
		ON DUPLICATE KEY UPDATE group_name = VALUES(group_name), expires_at = VALUES(expires_at)`,
		workflowID, group, s.routeExpiry())
	return err
}

// advisoryLockName hashes the key: GET_LOCK names are capped at 64
// chars and idempotency keys can be longer.
func advisoryLockName(prefix, key string) string {
	sum := sha256.Sum256([]byte(key))
	return prefix + hex.EncodeToString(sum[:])[:48]
}

func (s *mariaStore) WithIdemLock(ctx context.Context, key string, fn func(IdemTx) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	name := advisoryLockName("idem:", key)
	timeoutSec := int(s.lockTimeout.Seconds())
	if timeoutSec < 1 {
		timeoutSec = 1
	}
	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?, ?)", name, timeoutSec).Scan(&got); err != nil {
		return fmt.Errorf("get_lock: %w", err)
	}
	if !got.Valid || got.Int64 != 1 {
		return ErrIdemLockTimeout
	}
	defer func() {
		// Release on the same session; use a fresh context so a
		// cancelled request does not strand the lock until the
		// connection is recycled.
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var released sql.NullInt64
		_ = conn.QueryRowContext(rctx, "SELECT RELEASE_LOCK(?)", name).Scan(&released)
	}()
	return fn(mariaTx{s})
}

type mariaTx struct{ s *mariaStore }

func (t mariaTx) Lookup(ctx context.Context, key string) (IdemRecord, bool, error) {
	var rec IdemRecord
	var wf, group sql.NullString
	err := t.s.db.QueryRowContext(ctx, `
		SELECT digest, state, workflow_id, group_name FROM idempotency_key
		WHERE idem_key = ? AND expires_at > NOW(3)`, key).
		Scan(&rec.Digest, &rec.State, &wf, &group)
	if err == sql.ErrNoRows {
		return IdemRecord{}, false, nil
	}
	if err != nil {
		return IdemRecord{}, false, err
	}
	rec.WorkflowID, rec.Group = wf.String, group.String
	return rec, true, nil
}

func (t mariaTx) RecordCreated(ctx context.Context, key, digest, workflowID, group string) error {
	tx, err := t.s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO workflow_route (workflow_id, group_name, created_at, expires_at)
		VALUES (?, ?, NOW(3), ?)
		ON DUPLICATE KEY UPDATE group_name = VALUES(group_name), expires_at = VALUES(expires_at)`,
		workflowID, group, t.s.routeExpiry()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO idempotency_key (idem_key, digest, state, workflow_id, group_name, created_at, expires_at)
		VALUES (?, ?, 'created', ?, ?, NOW(3), ?)
		ON DUPLICATE KEY UPDATE digest = VALUES(digest), state = 'created',
		  workflow_id = VALUES(workflow_id), group_name = VALUES(group_name),
		  created_at = NOW(3), expires_at = VALUES(expires_at)`,
		key, digest, workflowID, group, time.Now().Add(t.s.ttl.idem)); err != nil {
		return err
	}
	return tx.Commit()
}

func (t mariaTx) RecordUnknown(ctx context.Context, key, digest string) error {
	_, err := t.s.db.ExecContext(ctx, `
		INSERT INTO idempotency_key (idem_key, digest, state, workflow_id, group_name, created_at, expires_at)
		VALUES (?, ?, 'unknown', NULL, NULL, NOW(3), ?)
		ON DUPLICATE KEY UPDATE digest = VALUES(digest), state = 'unknown',
		  workflow_id = NULL, group_name = NULL,
		  created_at = NOW(3), expires_at = VALUES(expires_at)`,
		key, digest, time.Now().Add(t.s.ttl.idem))
	return err
}

func (s *mariaStore) GroupStates(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT group_name, state FROM group_state")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, state string
		if err := rows.Scan(&name, &state); err != nil {
			return nil, err
		}
		out[name] = state
	}
	return out, rows.Err()
}

func (s *mariaStore) SetGroupState(ctx context.Context, name, state string) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO group_state (group_name, state, updated_at) VALUES (?, ?, NOW(3))
		ON DUPLICATE KEY UPDATE state = VALUES(state), updated_at = NOW(3)`, name, state)
	return err
}

// Cleanup deletes expired rows in batches. Only one replica runs it:
// GET_LOCK(..., 0) losers return (0, 0, nil).
func (s *mariaStore) Cleanup(ctx context.Context) (int64, int64, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer conn.Close()
	var got sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK('coordinator-cleanup', 0)").Scan(&got); err != nil {
		return 0, 0, err
	}
	if !got.Valid || got.Int64 != 1 {
		return 0, 0, nil // another replica is cleaning
	}
	defer func() {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var released sql.NullInt64
		_ = conn.QueryRowContext(rctx, "SELECT RELEASE_LOCK('coordinator-cleanup')").Scan(&released)
	}()
	var routes, idem int64
	for {
		res, err := s.db.ExecContext(ctx,
			"DELETE FROM workflow_route WHERE expires_at IS NOT NULL AND expires_at < NOW(3) LIMIT 1000")
		if err != nil {
			return routes, idem, err
		}
		n, _ := res.RowsAffected()
		routes += n
		if n < 1000 {
			break
		}
	}
	for {
		res, err := s.db.ExecContext(ctx,
			"DELETE FROM idempotency_key WHERE expires_at < NOW(3) LIMIT 1000")
		if err != nil {
			return routes, idem, err
		}
		n, _ := res.RowsAffected()
		idem += n
		if n < 1000 {
			break
		}
	}
	return routes, idem, nil
}
