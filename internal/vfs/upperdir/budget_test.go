package upperdir

import (
	"context"
	"errors"
	"testing"
)

type endless struct{ BaseTree }

func (endless) List(context.Context, string) ([]BaseEntry, error) {
	return []BaseEntry{{Name: "a", Dir: true}, {Name: "f"}}, nil
}

func TestAListingOfAMovedDirectoryEndsAtItsBudgetAndAtItsContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	s := &scanner{ctx: ctx, base: endless{}, left: NewBudget(1 << 20)}
	if err := s.listBase(BaseEntry{Name: "d", Dir: true}, "d", "d"); !errors.Is(err, ErrTooManyPaths) {
		t.Errorf("listBase = %v, want ErrTooManyPaths", err)
	}
	cancel()
	s.left = NewBudget(1 << 20)
	if err := s.listBase(BaseEntry{Name: "d", Dir: true}, "d", "d"); !errors.Is(err, context.Canceled) {
		t.Errorf("listBase after the end of its context = %v", err)
	}
}
