//go:build linux

package store_test

import (
	"context"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/store"
)

func TestTheWaitForAProcessEndsWithItsContextWhileTheProcessLives(t *testing.T) {
	t.Parallel()
	fd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		t.Skipf("no pidfd: %v", err)
	}
	defer unix.Close(fd)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := store.WaitPidfd(ctx, fd); err == nil {
		t.Fatal("the wait for a live process returned")
	}
}

func TestThePromotionLoopReportsTheTimeoutOnceAndRetriesUntilTheProcessOwnsTheCache(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		calls, owned := 0, store.ErrNodeCacheOwned
		var got []string
		store.PromoteLoop(t.Context(), func(context.Context) error {
			calls++
			if calls < 4 {
				return owned
			}
			return nil
		}, func(outcome string, _ time.Duration, _ error) { got = append(got, outcome) })
		if calls != 4 || len(got) != 2 || got[0] != "timeout" || got[1] != "promoted" {
			t.Fatalf("calls %d, reports %v: want 4 calls and one timeout, then promoted", calls, got)
		}
	})
}
