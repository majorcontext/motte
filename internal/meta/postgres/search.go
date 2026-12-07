package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/majorcontext/motte/meta"
)

func (s *Store) SearchManifest(ctx context.Context, repo, ref string) (meta.Manifest, error) {
	var m meta.Manifest
	err := s.Pool.QueryRow(ctx, `SELECT generation, body FROM search_manifests WHERE repo = $1 AND ref = $2`, repo, ref).Scan(&m.Generation, &m.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.Manifest{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.Manifest{}, fmt.Errorf("postgres: read search manifest: %w", err)
	}
	return m, nil
}

func (s *Store) SwapSearchManifest(ctx context.Context, repo, ref string, expect int64, body []byte, named, retired []string, at, notAfter time.Time) (int64, error) {
	if len(body) > meta.MaxSearchManifest {
		return 0, fmt.Errorf("postgres: swap search manifest: %d bytes is over %d", len(body), meta.MaxSearchManifest)
	}
	if named == nil {
		named = []string{}
	}
	if retired == nil {
		retired = []string{}
	}
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT deleting_at FROM pack_retired WHERE repo = $1 AND key = ANY($2::text[]) ORDER BY key COLLATE "C" FOR UPDATE`, repo, named)
		if err != nil {
			return err
		}
		claimed, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (bool, error) {
			var at *time.Time
			err := r.Scan(&at)
			return at != nil, err
		})
		if err != nil {
			return err
		}
		if slices.Contains(claimed, true) {
			return meta.ErrSearchLate
		}
		var stored bool
		if expect == 0 {
			err = tx.QueryRow(ctx, `WITH w AS (INSERT INTO search_manifests (repo, ref, generation, body) VALUES ($1, $2, 1, $3) ON CONFLICT (repo, ref) DO NOTHING RETURNING 1) SELECT EXISTS (SELECT 1 FROM w)`, repo, ref, body).Scan(&stored)
		} else {
			err = tx.QueryRow(ctx, `WITH w AS (UPDATE search_manifests SET generation = generation + 1, body = $4, updated_at = now() WHERE repo = $1 AND ref = $2 AND generation = $3 RETURNING 1) SELECT EXISTS (SELECT 1 FROM w)`, repo, ref, expect, body).Scan(&stored)
		}
		if err != nil {
			return err
		}
		if !stored {
			return meta.ErrManifestStale
		}
		if _, err := tx.Exec(ctx, `DELETE FROM pack_retired WHERE repo = $1 AND key = ANY($2::text[])`, repo, named); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO pack_retired (repo, key, retired_at) SELECT $1, k, $3 FROM (SELECT DISTINCT k FROM unnest($2::text[]) AS k WHERE k <> ALL($4::text[])) AS d ON CONFLICT (repo, key) DO UPDATE SET retired_at = EXCLUDED.retired_at WHERE pack_retired.deleting_at IS NULL`, repo, retired, at, named); err != nil {
			return err
		}
		if time.Now().After(notAfter) {
			return meta.ErrSearchLate
		}
		return nil
	}, repo)
	switch {
	case errors.Is(err, meta.ErrManifestStale), errors.Is(err, meta.ErrSearchLate):
		return 0, err
	case err != nil:
		return 0, opErr("swap search manifest", err)
	}
	return expect + 1, nil
}
