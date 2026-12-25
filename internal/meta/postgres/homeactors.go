package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"go.majorcontext.com/motte/meta"
)

func (s *Store) HomeActorID(ctx context.Context, home, workspace string) (string, error) {
	var id string
	err := s.Pool.QueryRow(ctx, `
		SELECT a.id FROM workspaces w
		JOIN home_actors a ON a.home = $1 AND a.creator = w.creator AND a.workspace = CASE WHEN w.creator = '' THEN w.id ELSE '' END
		WHERE w.id = $2`, home, workspace).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		err = s.Pool.QueryRow(ctx, `
			INSERT INTO home_actors (id, home, creator, workspace)
			SELECT $1, $2, creator, CASE WHEN creator = '' THEN id ELSE '' END FROM workspaces WHERE id = $3
			ON CONFLICT (home, creator, workspace) DO UPDATE SET home = EXCLUDED.home RETURNING id`,
			meta.NewHomeActorID(), home, workspace).Scan(&id)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return "", meta.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("postgres: read home actor id: %w", err)
	}
	return id, nil
}

func (s *Store) HomeActor(ctx context.Context, id string) (meta.HomeActor, error) {
	var a meta.HomeActor
	err := s.Pool.QueryRow(ctx, `SELECT home, creator, workspace FROM home_actors WHERE id = $1`, id).Scan(&a.Home, &a.Creator, &a.Workspace)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, meta.ErrNotFound
	}
	if err != nil {
		return a, fmt.Errorf("postgres: read home actor: %w", err)
	}
	return a, nil
}
