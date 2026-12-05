//go:build linux

package fusemerged

import "testing"

func TestKernelAtLeast(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		rel  string
		want bool
	}{{"5.14.0", true}, {"5.13.9-generic", false}, {"6.8.0-1017-azure", true}, {"4.19.0-gvisor", false}, {"junk", false}} {
		if got := kernelAtLeast(c.rel, 5, 14); got != c.want {
			t.Errorf("kernelAtLeast(%q) = %v, want %v", c.rel, got, c.want)
		}
	}
}
