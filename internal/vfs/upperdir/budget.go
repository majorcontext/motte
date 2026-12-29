package upperdir

import (
	"context"
	"errors"
	"fmt"
)

// ErrTooManyPaths is the answer of a walk of a base directory that passed its budget.
var ErrTooManyPaths = errors.New("vfs: a directory of the base commit holds too many paths")

// DefaultBudget is the memory that the paths of one walk may take, about 1.4 million paths of 60 bytes.
const DefaultBudget = 256 << 20

const pathCost = 128

// Budget bounds a walk that names every path below a directory. A tree can name one subtree more than once, so the number
// of objects does not bound the paths.
type Budget struct{ left int }

func NewBudget(bytes int) *Budget { return &Budget{left: bytes} }

// Spend counts the path p, and fails when ctx ended or the budget is spent.
func (b *Budget) Spend(ctx context.Context, p string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.left -= pathCost + len(p); b.left < 0 {
		return fmt.Errorf("%w: stopped at %.200q", ErrTooManyPaths, p)
	}
	return nil
}
