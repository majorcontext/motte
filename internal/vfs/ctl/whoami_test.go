package ctl

import (
	"regexp"
	"sync"
	"testing"
)

func TestInstanceIsOneValueForAServerEvenWhenAskedAtOnce(t *testing.T) {
	t.Parallel()
	one, other := &Server{}, &Server{}
	got := make([]string, 16)
	var wg sync.WaitGroup
	for i := range got {
		wg.Go(func() { got[i] = one.instanceID() })
	}
	wg.Wait()
	for _, g := range got {
		if g != got[0] {
			t.Fatalf("one server named two instances: %q and %q", got[0], g)
		}
	}
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(got[0]) || other.instanceID() == got[0] {
		t.Fatalf("instance %q is not 128 bits of hex, or two servers share it", got[0])
	}
}
