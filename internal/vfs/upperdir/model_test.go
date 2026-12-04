package upperdir_test

import (
	"testing"

	"github.com/majorcontext/motte/internal/vfs/upperdir/simkit"
)

// TestScanMatchesOverlayModel runs random edit sequences against a model of the merged view and an upper
// directory built by the overlayfs rules. A wrong Scan loses, keeps or invents a file of the merged view.
func TestScanMatchesOverlayModel(t *testing.T) {
	t.Parallel()
	for seed := uint64(0); seed < 400; seed++ {
		s := simkit.New(seed)
		var ops []string
		for range 30 {
			if op := s.Step(); op != "" {
				ops = append(ops, op)
				if err := s.Check(); err != nil {
					t.Fatalf("seed %d after %v: %v", seed, ops, err)
				}
			}
		}
	}
}
