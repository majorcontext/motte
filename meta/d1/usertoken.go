package d1

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/majorcontext/motte/meta"
)

const userTokenColumns = `id, principal, scope, repos, created_at, expires_at, revoked_at`

func (s *Store) CreateUserToken(ctx context.Context, hash string, t meta.UserToken) error {
	repos, err := json.Marshal(append([]string{}, t.Repos...))
	if err != nil {
		return fmt.Errorf("d1: create user token: %w", err)
	}
	var expires any
	if !t.ExpiresAt.IsZero() {
		expires = t.ExpiresAt.UnixMicro()
	}
	res, err := s.write(ctx, "create user token", Q(`
		INSERT INTO user_tokens (id, hash, principal, scope, repos, created_at, expires_at)
		SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7 WHERE NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo IN (SELECT value FROM json_each(?5)))`,
		t.ID, hash, t.Principal, t.Scope, string(repos), micros(), expires))
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	if err == nil && res[0].Changes == 0 {
		return meta.ErrRepoDeleted
	}
	return err
}

func scanUserToken(row Row) (meta.UserToken, error) {
	var t meta.UserToken
	var repos string
	var created int64
	var expires, revoked sql.NullInt64
	if err := row.Scan(&t.ID, &t.Principal, &t.Scope, &repos, &created, &expires, &revoked); err != nil {
		return meta.UserToken{}, err
	}
	if err := json.Unmarshal([]byte(repos), &t.Repos); err != nil {
		return meta.UserToken{}, err
	}
	t.CreatedAt = time.UnixMicro(created).UTC()
	if expires.Valid {
		t.ExpiresAt = time.UnixMicro(expires.Int64).UTC()
	}
	if revoked.Valid {
		t.RevokedAt = time.UnixMicro(revoked.Int64).UTC()
	}
	return t, nil
}

func (s *Store) UserTokenByHash(ctx context.Context, hash string) (meta.UserToken, error) {
	rows, err := s.read(ctx, "read user token", `SELECT `+userTokenColumns+` FROM user_tokens WHERE hash = ?`, hash)
	if err != nil {
		return meta.UserToken{}, err
	}
	if len(rows) == 0 {
		return meta.UserToken{}, meta.ErrNotFound
	}
	t, err := scanUserToken(rows[0])
	if err != nil {
		return meta.UserToken{}, fmt.Errorf("d1: read user token: %w", err)
	}
	return t, nil
}

// UserTokens lists in pages by the key of its order.
func (s *Store) UserTokens(ctx context.Context) ([]meta.UserToken, error) {
	var out []meta.UserToken
	created, id, n := int64(MaxInt), "", s.page(100)
	for {
		rows, err := s.read(ctx, "list user tokens", `SELECT `+userTokenColumns+` FROM user_tokens
			WHERE created_at < ?1 OR (created_at = ?1 AND id < ?2) ORDER BY created_at DESC, id DESC LIMIT ?3`, created, id, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			t, err := scanUserToken(row)
			if err != nil {
				return nil, fmt.Errorf("d1: list user tokens: %w", err)
			}
			created, id = t.CreatedAt.UnixMicro(), t.ID
			out = append(out, t)
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

func (s *Store) RevokeUserToken(ctx context.Context, id string) error {
	res, err := s.write(ctx, "revoke user token", Q(`UPDATE user_tokens SET revoked_at = COALESCE(revoked_at, ?) WHERE id = ?`, micros(), id))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return meta.ErrNotFound
	}
	return nil
}
