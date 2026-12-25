package d1

import (
	"context"
	"database/sql"
	"errors"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) HomeActorID(ctx context.Context, home, workspace string) (string, error) {
	var id string
	err := s.readOne(ctx, "read home actor id", []any{&id}, sqlcore.ReadHomeActorID, home, workspace)
	if !errors.Is(err, sql.ErrNoRows) {
		return id, err
	}
	res, err := s.write(ctx, "add home actor", Q(sqlcore.AddHomeActor, meta.NewHomeActorID(), home, workspace, micros()))
	if err != nil {
		return "", err
	}
	if err = scanFirst(res[0].Rows, "add home actor", []any{&id}); errors.Is(err, sql.ErrNoRows) {
		err = meta.ErrNotFound
	}
	return id, err
}

func (s *Store) HomeActor(ctx context.Context, id string) (meta.HomeActor, error) {
	var a meta.HomeActor
	err := s.readOne(ctx, "read home actor", []any{&a.Home, &a.Creator, &a.Workspace}, sqlcore.ReadHomeActor, id)
	if errors.Is(err, sql.ErrNoRows) {
		return a, meta.ErrNotFound
	}
	return a, err
}
