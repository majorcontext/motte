package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) HomeActorID(ctx context.Context, home, workspace string) (string, error) {
	var id string
	err := s.db.QueryRowContext(ctx, sqlcore.ReadHomeActorID, home, workspace).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		err = s.db.QueryRowContext(ctx, sqlcore.AddHomeActor, meta.NewHomeActorID(), home, workspace, micros()).Scan(&id)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", meta.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("sqlite: read home actor id: %w", err)
	}
	return id, nil
}

func (s *Store) HomeActor(ctx context.Context, id string) (meta.HomeActor, error) {
	var a meta.HomeActor
	err := s.db.QueryRowContext(ctx, sqlcore.ReadHomeActor, id).Scan(&a.Home, &a.Creator, &a.Workspace)
	if errors.Is(err, sql.ErrNoRows) {
		return a, meta.ErrNotFound
	}
	if err != nil {
		return a, fmt.Errorf("sqlite: read home actor: %w", err)
	}
	return a, nil
}
