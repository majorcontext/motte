package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
	"github.com/majorcontext/motte/meta"
)

func (s *Store) SearchManifest(ctx context.Context, repo, ref string) (meta.Manifest, error) {
	var m meta.Manifest
	err := s.db.QueryRowContext(ctx, `SELECT generation, body FROM search_manifests WHERE repo = ? AND ref = ?`, repo, ref).Scan(&m.Generation, &m.Body)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Manifest{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.Manifest{}, fmt.Errorf("sqlite: read search manifest: %w", err)
	}
	return m, nil
}

var errSearchLost = errors.New("sqlite: search manifest swap lost")

func (s *Store) SwapSearchManifest(ctx context.Context, repo, ref string, expect int64, body []byte, named, retired []string, at, notAfter time.Time) (int64, error) {
	if len(body) > meta.MaxSearchManifest {
		return 0, fmt.Errorf("sqlite: swap search manifest: %d bytes is over %d", len(body), meta.MaxSearchManifest)
	}
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		for _, k := range named {
			var deleting bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pack_retired WHERE repo = ? AND key = ? AND deleting_at IS NOT NULL)`, repo, k).Scan(&deleting); err != nil {
				return err
			}
			if deleting {
				return meta.ErrSearchLate
			}
		}
		var res sql.Result
		var err error
		if expect == 0 {
			res, err = tx.ExecContext(ctx, `INSERT INTO search_manifests (repo, ref, generation, body, updated_at) SELECT ?1, ?2, 1, ?3, ?4 WHERE `+sqlcore.NotDeleted("?1")+` ON CONFLICT (repo, ref) DO NOTHING`, repo, ref, body, micros())
		} else {
			res, err = tx.ExecContext(ctx, `UPDATE search_manifests SET generation = generation + 1, body = ?, updated_at = ? WHERE repo = ? AND ref = ? AND generation = ? AND `+sqlcore.NotDeleted("search_manifests.repo"), body, micros(), repo, ref, expect)
		}
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return errSearchLost
		}
		for _, k := range named {
			if _, err := tx.ExecContext(ctx, `DELETE FROM pack_retired WHERE repo = ? AND key = ?`, repo, k); err != nil {
				return err
			}
		}
		for _, k := range retired {
			if slices.Contains(named, k) {
				continue
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO pack_retired (repo, key, retired_at) VALUES (?1, ?2, ?3) ON CONFLICT (repo, key) DO UPDATE SET retired_at = excluded.retired_at WHERE deleting_at IS NULL`, repo, k, at.UnixMicro()); err != nil {
				return err
			}
		}
		if time.Now().After(notAfter) {
			return meta.ErrSearchLate
		}
		return nil
	})
	switch {
	case errors.Is(err, errSearchLost):
		return 0, s.lostOr(ctx, repo, func() error { return meta.ErrManifestStale })
	case errors.Is(err, meta.ErrSearchLate):
		return 0, err
	case err != nil:
		return 0, fmt.Errorf("sqlite: swap search manifest: %w", err)
	}
	return expect + 1, nil
}
