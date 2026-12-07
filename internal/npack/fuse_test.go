package npack

import (
	"math/rand/v2"
	"testing"
)

func TestFuseHasNoFalseNegativesAndFewFalsePositives(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(3, 4))
	for _, n := range []int{1, 2, 3, 10, 1000, 200000} {
		keys := make([]uint64, n)
		for i := range keys {
			keys[i] = r.Uint64()
		}
		f, err := parseFuse(buildFuse(keys))
		if err != nil {
			t.Fatalf("n %d: %v", n, err)
		}
		for _, k := range keys {
			if !f.contains(k) {
				t.Fatalf("n %d: key %x missing", n, k)
			}
		}
		fp := 0
		for range 100000 {
			if f.contains(r.Uint64()) {
				fp++
			}
		}
		if fp > 1000 || n >= 100000 && float64(len(f.fp)) > 1.2*float64(n) {
			t.Errorf("n %d: %d false positives in 100000, %d bytes", n, fp, len(f.fp))
		}
	}
}
