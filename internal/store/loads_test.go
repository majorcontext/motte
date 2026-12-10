package store

import (
	"context"
	"testing"
	"time"
)

func TestASharedLoadCarriesNothingThatTheRequestOwns(t *testing.T) {
	t.Parallel()
	s := New(nil, nil)
	calls := 0
	ctx := WithDeepHook(context.Background(), func() { calls++ })
	res := <-s.shared(ctx, "k", time.Minute, func(load context.Context) (any, error) {
		deepProbe(load, deepProbes)
		return nil, nil
	})
	if res.Err != nil {
		t.Fatal(res.Err)
	}
	if calls != 0 {
		t.Errorf("a shared flight called the hook of the request that started it %d times", calls)
	}
}
