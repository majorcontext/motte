package d1

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
	"github.com/majorcontext/motte/meta"
)

type probe struct{ s *Store }

func (s *Store) probe() sqlcore.Probe { return probe{s} }

func (p probe) Fence(ctx context.Context, ws string) (meta.Fence, error) { return p.s.fence(ctx, ws) }

func (p probe) OpHeads(ctx context.Context, ws string) (meta.OpHeads, error) {
	return p.s.OpHeads(ctx, ws)
}

func (p probe) Ref(ctx context.Context, repo, name string) (meta.Ref, error) {
	return p.s.Ref(ctx, repo, name)
}

func (p probe) CursorExists(ctx context.Context, id string, partition int) (bool, error) {
	var found bool
	err := p.s.readOne(ctx, "read subscription", []any{&found}, `SELECT EXISTS (SELECT 1 FROM subscription_cursors WHERE sub_id = ? AND partition = ?)`, id, partition)
	return found, err
}

func (p probe) LandLeaseHeld(ctx context.Context, repo, ref, owner string, now time.Time) (bool, error) {
	var held bool
	err := p.s.readOne(ctx, "read land lease", []any{&held}, `SELECT `+sqlcore.LeaseHeld, repo, ref, owner, now.UnixMicro())
	return held, err
}

func (p probe) LandLeaseEnd(ctx context.Context, repo, ref string) (time.Time, error) {
	var end int64
	err := p.s.readOne(ctx, "read land lease end", []any{&end}, `SELECT lease_until FROM land_leases WHERE repo = ? AND ref = ?`, repo, ref)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, meta.ErrNotFound
	}
	return time.UnixMicro(end), err
}

func (p probe) LandItem(ctx context.Context, repo, id string) (meta.LandItem, error) {
	return p.s.LandItem(ctx, repo, id)
}
