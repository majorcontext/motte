package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) CreateKey(ctx context.Context, k meta.Key, actor meta.Actor) error {
	scopes, err := json.Marshal(append([]string{}, k.Scopes...))
	if err != nil {
		return fmt.Errorf("sqlite: create key: %w", err)
	}
	repos, err := json.Marshal(append([]string{}, k.Repos...))
	if err != nil {
		return fmt.Errorf("sqlite: create key: %w", err)
	}
	err = inTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO keys (kid, principal, public, class, scopes, repos, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			k.Kid, k.Principal, append([]byte{}, k.Public...), string(k.Class), string(scopes), string(repos), micros()); err != nil {
			return err
		}
		return keyAudit(ctx, tx, meta.KeyAudit(meta.KeyAddRoute, meta.KeyAdded, k.Kid, actor))
	})
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	if err != nil {
		return fmt.Errorf("sqlite: create key: %w", err)
	}
	return nil
}

func (s *Store) Keys(ctx context.Context) ([]meta.Key, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+sqlcore.KeyColumns+` FROM `+sqlcore.KeyRows+` ORDER BY created_at, kid`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list keys: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.Key
	for rows.Next() {
		var k meta.Key
		var class, scopes, repos string
		var created int64
		var revoked, expires sql.NullInt64
		if err := rows.Scan(&k.Kid, &k.Principal, &k.Public, &class, &scopes, &repos, &created, &revoked, &expires); err != nil {
			return nil, fmt.Errorf("sqlite: list keys: %w", err)
		}
		if err := json.Unmarshal([]byte(scopes), &k.Scopes); err != nil {
			return nil, fmt.Errorf("sqlite: list keys: %w", err)
		}
		if err := json.Unmarshal([]byte(repos), &k.Repos); err != nil {
			return nil, fmt.Errorf("sqlite: list keys: %w", err)
		}
		k.Class, k.CreatedAt = meta.KeyClass(class), time.UnixMicro(created).UTC()
		if len(k.Public) == 0 {
			k.Public = nil
		}
		if revoked.Valid {
			k.RevokedAt = time.UnixMicro(revoked.Int64).UTC()
		}
		if expires.Valid {
			k.ExpiresAt = time.UnixMicro(expires.Int64).UTC()
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

func (s *Store) PutNodeKey(ctx context.Context, k meta.Key, now time.Time, actor meta.Actor) (bool, error) {
	created := false
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		var node string
		var revoked bool
		err := tx.QueryRowContext(ctx, sqlcore.NodeKeyState, k.Kid).Scan(&node, &revoked)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		created = err != nil
		res, err := tx.ExecContext(ctx, sqlcore.PutNodeKey, k.Kid, k.Principal, k.Public, now.UnixMicro(), k.ExpiresAt.UnixMicro(), meta.MaxNodeKeys)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return errors.Join(err, sqlcore.NodeKeyRefused(!created, node, k.Principal, revoked))
		}
		if !created {
			return nil
		}
		return keyAudit(ctx, tx, meta.KeyAudit(meta.KeyAddRoute, meta.KeyAdded, k.Kid, actor))
	})
	if err != nil {
		return false, fmt.Errorf("sqlite: put node key: %w", err)
	}
	return created, nil
}

func (s *Store) PruneNodeKeys(ctx context.Context, before time.Time) error {
	if _, err := s.db.ExecContext(ctx, sqlcore.PruneNodeKeys, before.UnixMicro()); err != nil {
		return fmt.Errorf("sqlite: prune node keys: %w", err)
	}
	return nil
}

func (s *Store) SetKeyRepos(ctx context.Context, kid string, repos []string, actor meta.Actor) error {
	list, err := json.Marshal(append([]string{}, repos...))
	if err != nil {
		return fmt.Errorf("sqlite: set key repos: %w", err)
	}
	err = inTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, sqlcore.SetKeyRepos, string(list), kid)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return meta.ErrNotFound
		}
		return keyAudit(ctx, tx, meta.KeyAudit(meta.KeyReposRoute, meta.KeyReplaced, kid, actor))
	})
	if err != nil && !errors.Is(err, meta.ErrNotFound) {
		return fmt.Errorf("sqlite: set key repos: %w", err)
	}
	return err
}

func (s *Store) RevokeKey(ctx context.Context, kid string, actor meta.Actor) error {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		if meta.IsAgentKid(kid) {
			if _, err := tx.ExecContext(ctx, sqlcore.RevokeAgentKey, kid, micros()); err != nil {
				return err
			}
		} else {
			revoke := sqlcore.RevokeKey
			if sqlcore.IsNodeKid(kid) {
				revoke = sqlcore.RevokeNodeKey
			}
			res, err := tx.ExecContext(ctx, revoke, micros(), kid)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				return meta.ErrNotFound
			}
		}
		return keyAudit(ctx, tx, meta.KeyAudit(meta.KeyRevokeRoute, meta.KeyRevoked, kid, actor))
	})
	if errors.Is(err, meta.ErrNotFound) {
		return err
	}
	if err != nil {
		return fmt.Errorf("sqlite: revoke key: %w", err)
	}
	return nil
}

// keyAudit stores the audit entry of a key change in the transaction of the change.
func keyAudit(ctx context.Context, tx *sql.Tx, e meta.AuditEntry) error {
	a := e.Actor
	_, err := tx.ExecContext(ctx, sqlcore.AuditInsert, e.ID, micros(), e.Route, e.Repo, e.Ref, e.Result,
		a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID)
	return err
}

func (s *Store) AppendAudit(ctx context.Context, e meta.AuditEntry) error {
	if e.ID == "" {
		e.ID = meta.NewAuditID()
	}
	at := micros()
	if !e.At.IsZero() {
		at = e.At.UnixMicro()
	}
	_, err := s.db.ExecContext(ctx, sqlcore.AuditInsert, e.ID, at, e.Route, e.Repo, e.Ref, e.Result,
		e.Actor.Principal, e.Actor.Device, e.Actor.Agent, e.Actor.Label, string(e.Actor.Class), e.RequestID)
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	if err != nil {
		return fmt.Errorf("sqlite: append audit: %w", err)
	}
	return nil
}

func (s *Store) Audit(ctx context.Context, f meta.AuditFilter, cursor string, limit int) ([]meta.AuditEntry, string, error) {
	limit = meta.AuditLimit(limit)
	before, beforeID := int64(math.MaxInt64), ""
	if cursor != "" {
		at, id, err := meta.ParseAuditCursor(cursor)
		if err != nil {
			return nil, "", err
		}
		before, beforeID = at.UnixMicro(), id
	}
	var since int64
	if !f.Since.IsZero() {
		since = f.Since.UnixMicro()
	}
	rows, err := s.db.QueryContext(ctx, sqlcore.AuditSelect, f.Principal, f.Kid, f.Repo, since, before, beforeID, limit+1)
	if err != nil {
		return nil, "", fmt.Errorf("sqlite: list audit: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.AuditEntry
	for rows.Next() {
		var e meta.AuditEntry
		var at int64
		var class string
		if err := rows.Scan(&e.ID, &at, &e.Route, &e.Repo, &e.Ref, &e.Result, &e.Actor.Principal, &e.Actor.Device, &e.Actor.Agent, &e.Actor.Label, &class, &e.RequestID); err != nil {
			return nil, "", fmt.Errorf("sqlite: list audit: %w", err)
		}
		e.At, e.Actor.Class = time.UnixMicro(at).UTC(), meta.KeyClass(class)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("sqlite: list audit: %w", err)
	}
	page, next := meta.AuditPage(out, limit)
	return page, next, nil
}
