package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) CreateKey(ctx context.Context, k meta.Key, actor meta.Actor) error {
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO keys (kid, principal, public, class, scopes, repos) VALUES ($1, $2, $3, $4, $5, $6)`,
			k.Kid, k.Principal, append([]byte{}, k.Public...), string(k.Class), append([]string{}, k.Scopes...), append([]string{}, k.Repos...)); err != nil {
			return err
		}
		return insertAudit(ctx, tx, meta.KeyAudit(meta.KeyAddRoute, meta.KeyAdded, k.Kid, actor))
	})
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	return opErr("create key", err)
}

// inTx runs fn in a transaction that commits when fn returns nil.
func (s *Store) inTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) Keys(ctx context.Context) ([]meta.Key, error) {
	rows, err := s.Pool.Query(ctx, `SELECT kid, principal, public, class, scopes, repos, created_at, revoked_at, NULL::timestamptz FROM keys
		UNION ALL SELECT kid, node, public, 'node', '{}', '{}', created_at, revoked_at, expires_at FROM node_keys ORDER BY created_at, kid`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list keys: %w", err)
	}
	defer rows.Close()
	var out []meta.Key
	for rows.Next() {
		var k meta.Key
		var class string
		var revoked, expires *time.Time
		if err := rows.Scan(&k.Kid, &k.Principal, &k.Public, &class, &k.Scopes, &k.Repos, &k.CreatedAt, &revoked, &expires); err != nil {
			return nil, fmt.Errorf("postgres: list keys: %w", err)
		}
		k.Class, k.CreatedAt = meta.KeyClass(class), k.CreatedAt.UTC()
		if len(k.Public) == 0 {
			k.Public = nil
		}
		if revoked != nil {
			k.RevokedAt = revoked.UTC()
		}
		if expires != nil {
			k.ExpiresAt = expires.UTC()
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// PutNodeKey locks the table against other writers, because the limit counts rows that another key of the node adds.
func (s *Store) PutNodeKey(ctx context.Context, k meta.Key, now time.Time, actor meta.Actor) (bool, error) {
	created := false
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `LOCK TABLE node_keys IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		var node string
		var revoked bool
		err := tx.QueryRow(ctx, `SELECT node, revoked_at IS NOT NULL FROM node_keys WHERE kid = $1`, k.Kid).Scan(&node, &revoked)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		created = err != nil
		tag, err := tx.Exec(ctx, `INSERT INTO node_keys (kid, node, public, created_at, expires_at) SELECT $1, $2, $3, $4, $5
			WHERE (SELECT count(*) FROM node_keys WHERE node = $2 AND kid <> $1 AND revoked_at IS NULL AND expires_at > $4) < $6
			ON CONFLICT (kid) DO UPDATE SET expires_at = GREATEST(node_keys.expires_at, excluded.expires_at)
			WHERE node_keys.revoked_at IS NULL AND node_keys.node = excluded.node`, k.Kid, k.Principal, k.Public, now, k.ExpiresAt, meta.MaxNodeKeys)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return sqlcore.NodeKeyRefused(!created, node, k.Principal, revoked)
		}
		if !created {
			return nil
		}
		return insertAudit(ctx, tx, meta.KeyAudit(meta.KeyAddRoute, meta.KeyAdded, k.Kid, actor))
	})
	if err != nil {
		return false, opErr("put node key", err)
	}
	return created, nil
}

func (s *Store) PruneNodeKeys(ctx context.Context, before time.Time) error {
	if _, err := s.Pool.Exec(ctx, `DELETE FROM node_keys WHERE expires_at < $1`, before); err != nil {
		return opErr("prune node keys", err)
	}
	return nil
}

func (s *Store) SetKeyRepos(ctx context.Context, kid string, repos []string, actor meta.Actor) error {
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE keys SET repos = $2 WHERE kid = $1 AND class = 'server' AND revoked_at IS NULL`, kid, append([]string{}, repos...))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return meta.ErrNotFound
		}
		return insertAudit(ctx, tx, meta.KeyAudit(meta.KeyReposRoute, meta.KeyReplaced, kid, actor))
	})
	if errors.Is(err, meta.ErrNotFound) {
		return err
	}
	return opErr("set key repos", err)
}

func (s *Store) RevokeKey(ctx context.Context, kid string, actor meta.Actor) error {
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if meta.IsAgentKid(kid) {
			if _, err := tx.Exec(ctx, `INSERT INTO keys (kid, principal, public, class, scopes, repos, revoked_at) VALUES ($1, '', ''::bytea, 'agent', '{}', '{}', now())
				ON CONFLICT (kid) DO UPDATE SET revoked_at = COALESCE(keys.revoked_at, excluded.revoked_at)`, kid); err != nil {
				return err
			}
		} else {
			table := "keys"
			if sqlcore.IsNodeKid(kid) {
				table = "node_keys"
			}
			tag, err := tx.Exec(ctx, `UPDATE `+table+` SET revoked_at = COALESCE(revoked_at, now()) WHERE kid = $1`, kid)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return meta.ErrNotFound
			}
		}
		return insertAudit(ctx, tx, meta.KeyAudit(meta.KeyRevokeRoute, meta.KeyRevoked, kid, actor))
	})
	if errors.Is(err, meta.ErrNotFound) {
		return err
	}
	return opErr("revoke key", err)
}

func (s *Store) AppendAudit(ctx context.Context, e meta.AuditEntry) error {
	if e.ID == "" {
		e.ID = meta.NewAuditID()
	}
	var at *time.Time
	if !e.At.IsZero() {
		at = &e.At
	}
	_, err := s.Pool.Exec(ctx, auditInsert, e.ID, at, e.Route, e.Repo, e.Ref, e.Result,
		e.Actor.Principal, e.Actor.Device, e.Actor.Agent, e.Actor.Label, string(e.Actor.Class), e.RequestID)
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	return opErr("append audit", err)
}

const auditInsert = `INSERT INTO audit (id, at, route, repo, ref, result, principal, device, agent, label, class, request_id)
	VALUES ($1, COALESCE($2, now()), $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`

// insertAudit stores the audit entry of a write in the transaction of the write.
func insertAudit(ctx context.Context, tx pgx.Tx, e meta.AuditEntry) error {
	a := e.Actor
	_, err := tx.Exec(ctx, auditInsert, e.ID, nil, e.Route, e.Repo, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID)
	return err
}

func (s *Store) Audit(ctx context.Context, f meta.AuditFilter, cursor string, limit int) ([]meta.AuditEntry, string, error) {
	limit = meta.AuditLimit(limit)
	var before *time.Time
	var beforeID string
	if cursor != "" {
		at, id, err := meta.ParseAuditCursor(cursor)
		if err != nil {
			return nil, "", err
		}
		before, beforeID = &at, id
	}
	var since *time.Time
	if !f.Since.IsZero() {
		since = &f.Since
	}
	rows, err := s.Pool.Query(ctx, `SELECT id, at, route, repo, ref, result, principal, device, agent, label, class, request_id FROM audit
		WHERE ($1 = '' OR principal = $1) AND ($2 = '' OR device = $2 OR agent = $2) AND ($3 = '' OR repo = $3)
			AND ($4::timestamptz IS NULL OR at >= $4) AND ($5::timestamptz IS NULL OR at < $5 OR (at = $5 AND id COLLATE "C" < $6))
		ORDER BY at DESC, id COLLATE "C" DESC LIMIT $7`, f.Principal, f.Kid, f.Repo, since, before, beforeID, limit+1)
	if err != nil {
		return nil, "", fmt.Errorf("postgres: list audit: %w", err)
	}
	defer rows.Close()
	var out []meta.AuditEntry
	for rows.Next() {
		var e meta.AuditEntry
		var class string
		if err := rows.Scan(&e.ID, &e.At, &e.Route, &e.Repo, &e.Ref, &e.Result, &e.Actor.Principal, &e.Actor.Device, &e.Actor.Agent, &e.Actor.Label, &class, &e.RequestID); err != nil {
			return nil, "", fmt.Errorf("postgres: list audit: %w", err)
		}
		e.At, e.Actor.Class = e.At.UTC(), meta.KeyClass(class)
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("postgres: list audit: %w", err)
	}
	page, next := meta.AuditPage(out, limit)
	return page, next, nil
}
