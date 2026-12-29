package d1

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) CreateKey(ctx context.Context, k meta.Key, actor meta.Actor) error {
	scopes, err := json.Marshal(append([]string{}, k.Scopes...))
	if err != nil {
		return fmt.Errorf("d1: create key: %w", err)
	}
	repos, err := json.Marshal(append([]string{}, k.Repos...))
	if err != nil {
		return fmt.Errorf("d1: create key: %w", err)
	}
	_, err = s.write(ctx, "create key", Q(`INSERT INTO keys (kid, principal, public, class, scopes, repos, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		k.Kid, k.Principal, append([]byte{}, k.Public...), string(k.Class), string(scopes), string(repos), micros()),
		keyAuditStmt(sqlcore.KeyAuditInsert, meta.KeyAudit(meta.KeyAddRoute, meta.KeyAdded, k.Kid, actor)))
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	return err
}

// Keys lists in pages by the key of its order.
func (s *Store) Keys(ctx context.Context) ([]meta.Key, error) {
	var out []meta.Key
	created, kid, n := int64(-MaxInt), "", s.page(100)
	for {
		rows, err := s.read(ctx, "list keys", `SELECT `+sqlcore.KeyColumns+` FROM `+sqlcore.KeyRows+`
			WHERE created_at > ?1 OR (created_at = ?1 AND kid > ?2) ORDER BY created_at, kid LIMIT ?3`, created, kid, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var k meta.Key
			var class, scopes, repos string
			var at int64
			var revoked, expires sql.NullInt64
			if err := row.Scan(&k.Kid, &k.Principal, &k.Public, &class, &scopes, &repos, &at, &revoked, &expires); err != nil {
				return nil, fmt.Errorf("d1: list keys: %w", err)
			}
			if err := json.Unmarshal([]byte(scopes), &k.Scopes); err != nil {
				return nil, fmt.Errorf("d1: list keys: %w", err)
			}
			if err := json.Unmarshal([]byte(repos), &k.Repos); err != nil {
				return nil, fmt.Errorf("d1: list keys: %w", err)
			}
			k.Class, k.CreatedAt = meta.KeyClass(class), time.UnixMicro(at).UTC()
			if len(k.Public) == 0 {
				k.Public = nil
			}
			if revoked.Valid {
				k.RevokedAt = time.UnixMicro(revoked.Int64).UTC()
			}
			if expires.Valid {
				k.ExpiresAt = time.UnixMicro(expires.Int64).UTC()
			}
			created, kid = at, k.Kid
			out = append(out, k)
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

func (s *Store) PutNodeKey(ctx context.Context, k meta.Key, now time.Time, actor meta.Actor) (bool, error) {
	e := meta.KeyAudit(meta.KeyAddRoute, meta.KeyAdded, k.Kid, actor)
	put := []any{k.Kid, k.Principal, k.Public, now.UnixMicro(), k.ExpiresAt.UnixMicro(), meta.MaxNodeKeys}
	audit := append(put[:len(put):len(put)], e.ID, micros(), e.Route, e.Repo, e.Ref, e.Result, e.Actor.Principal, e.Actor.Device, e.Actor.Agent, e.Actor.Label, string(e.Actor.Class), e.RequestID)
	res, err := s.write(ctx, "put node key", Q(sqlcore.NodeKeyAuditInsert, audit...), Q(sqlcore.PutNodeKey, put...))
	if err != nil {
		return false, err
	}
	if res[1].Changes != 0 {
		return res[0].Changes != 0, nil
	}
	var node string
	var revoked bool
	err = s.readOne(ctx, "read node key", []any{&node, &revoked}, sqlcore.NodeKeyState, k.Kid)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	return false, sqlcore.NodeKeyRefused(err == nil, node, k.Principal, revoked)
}

func (s *Store) PruneNodeKeys(ctx context.Context, before time.Time) error {
	_, err := s.write(ctx, "prune node keys", Q(sqlcore.PruneNodeKeys, before.UnixMicro()))
	return err
}

func (s *Store) SetKeyRepos(ctx context.Context, kid string, repos []string, actor meta.Actor) error {
	list, err := json.Marshal(append([]string{}, repos...))
	if err != nil {
		return fmt.Errorf("d1: set key repos: %w", err)
	}
	res, err := s.write(ctx, "set key repos", Q(sqlcore.SetKeyRepos, string(list), kid),
		keyAuditStmt(sqlcore.KeyReposAuditInsert, meta.KeyAudit(meta.KeyReposRoute, meta.KeyReplaced, kid, actor)))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return meta.ErrNotFound
	}
	return nil
}

func (s *Store) RevokeKey(ctx context.Context, kid string, actor meta.Actor) error {
	change, audit := Q(sqlcore.RevokeKey, micros(), kid), sqlcore.KeyAuditInsert
	switch {
	case meta.IsAgentKid(kid):
		change = Q(sqlcore.RevokeAgentKey, kid, micros())
	case sqlcore.IsNodeKid(kid):
		change, audit = Q(sqlcore.RevokeNodeKey, micros(), kid), sqlcore.NodeKeyRevokeAuditInsert
	}
	res, err := s.write(ctx, "revoke key", change, keyAuditStmt(audit, meta.KeyAudit(meta.KeyRevokeRoute, meta.KeyRevoked, kid, actor)))
	if err != nil {
		return err
	}
	if !meta.IsAgentKid(kid) && res[0].Changes == 0 {
		return meta.ErrNotFound
	}
	return nil
}

// keyAuditStmt stores the audit entry of a key change with insert, whose condition the key meets in the batch of the change.
func keyAuditStmt(insert string, e meta.AuditEntry) Stmt {
	a := e.Actor
	return Q(insert, e.ID, micros(), e.Route, e.Repo, e.Ref, e.Result, a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID, e.Ref)
}

func (s *Store) AppendAudit(ctx context.Context, e meta.AuditEntry) error {
	if e.ID == "" {
		e.ID = meta.NewAuditID()
	}
	at := micros()
	if !e.At.IsZero() {
		at = e.At.UnixMicro()
	}
	_, err := s.write(ctx, "append audit", Q(sqlcore.AuditInsert, e.ID, at, e.Route, e.Repo, e.Ref, e.Result,
		e.Actor.Principal, e.Actor.Device, e.Actor.Agent, e.Actor.Label, string(e.Actor.Class), e.RequestID))
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	return err
}

func (s *Store) Audit(ctx context.Context, f meta.AuditFilter, cursor string, limit int) ([]meta.AuditEntry, string, error) {
	limit = meta.AuditLimit(limit)
	before, beforeID := int64(MaxInt), ""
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
	rows, err := s.read(ctx, "list audit", sqlcore.AuditSelect, f.Principal, f.Kid, f.Repo, since, before, beforeID, limit+1)
	if err != nil {
		return nil, "", err
	}
	out := make([]meta.AuditEntry, 0, len(rows))
	for _, row := range rows {
		var e meta.AuditEntry
		var at int64
		var class string
		if err := row.Scan(&e.ID, &at, &e.Route, &e.Repo, &e.Ref, &e.Result, &e.Actor.Principal, &e.Actor.Device, &e.Actor.Agent, &e.Actor.Label, &class, &e.RequestID); err != nil {
			return nil, "", fmt.Errorf("d1: list audit: %w", err)
		}
		e.At, e.Actor.Class = time.UnixMicro(at).UTC(), meta.KeyClass(class)
		out = append(out, e)
	}
	page, next := meta.AuditPage(out, limit)
	return page, next, nil
}
