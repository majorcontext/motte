package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func (s *Store) FenceTx(ctx context.Context, tx pgx.Tx, repoText string) error {
	return s.fence(ctx, tx, repoText)
}

func (s *Store) SetFenceHook(f func()) { s.fenceHook = f }

func (s *Store) SetAfterReadHook(f func()) { s.afterReadHook = f }

func (s *Store) SetAfterFenceHook(f func()) { s.afterFenceHook = f }

func (s *Store) SetRetireHook(f func()) { s.retireHook = f }
