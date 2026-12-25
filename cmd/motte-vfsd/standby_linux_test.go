//go:build linux

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// Catches a pod that forgets that it served, however many pods served after it and whatever the clock says.
func TestEveryPodThatServedIsKnownForGood(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for i := range 40 {
		p := pod{dir, "p" + strconv.Itoa(i)}
		if served, err := p.hasServed(); served || err != nil {
			t.Fatalf("the new pod %d served before: %v", i, err)
		}
		for range 2 {
			if err := p.markServed(); err != nil {
				t.Fatal(err)
			}
		}
		at := time.Unix(4_000_000_000-int64(i), 0)
		if err := os.Chtimes(p.servedPath(), at, at); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 40 {
		if served, err := (pod{dir, "p" + strconv.Itoa(i)}).hasServed(); !served || err != nil {
			t.Fatalf("the pod %d is forgotten: %v", i, err)
		}
	}
	missing := pod{filepath.Join(dir, "missing"), "p"}
	if err := missing.markServed(); err == nil || !strings.Contains(err.Error(), "could not be written at "+missing.servedPath()) {
		t.Fatalf("a record that was not written gave %v", err)
	}
	unsynced := pod{dir, "unsynced"}
	if err := os.Symlink("/dev/null", unsynced.servedPath()); err != nil {
		t.Fatal(err)
	}
	if err := unsynced.confirmServed(); err == nil {
		t.Fatal("a cold start trusts a record that an earlier start left and that cannot be synced")
	}
	if served, err := unsynced.hasServed(); !served || err != nil {
		t.Fatalf("a cold start removed the record of an earlier one: %v", err)
	}
	if _, err := (pod{filepath.Join(dir, "served-p1"), "p"}).hasServed(); err == nil {
		t.Fatal("a pod whose file cannot be looked up counts as one that never served")
	}
}

// Catches a standby that serves in the moment between the end of the plugin that serves and its next start. The minute
// is the contract of docs/design/csi-takeover.md.
func TestAStandbyServesOnlyAfterTheNodeWasFreeForAMinute(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start, waits := time.Now(), 0
		busyAt := func(times ...time.Duration) func() error {
			start, waits = time.Now(), 0
			return func() error {
				if slices.Contains(times, time.Since(start)) {
					return errNodeInUse
				}
				return nil
			}
		}
		waiting := func() { waits++ }
		if standBy(t.Context(), busyAt(), checkEvery, waiting) || time.Since(start) != 0 || waits != 0 {
			t.Fatalf("a node that was free at the first look was served after %v, with %d waits", time.Since(start), waits)
		}
		if standBy(t.Context(), busyAt(0, 55*time.Second), checkEvery, waiting) || time.Since(start) != 115*time.Second || waits != 1 {
			t.Fatalf("a node that was last in use after 55 s was served after %v, with %d waits, want a minute later and 1", time.Since(start), waits)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		if !standBy(ctx, func() error { return errors.New("no answer") }, checkEvery, waiting) {
			t.Fatal("a node whose state is not known was served")
		}
	})
}

func TestTakeoverWithoutAPodUIDIsRefused(t *testing.T) {
	t.Parallel()
	for _, uid := range []string{"", "../x", "a b"} {
		if _, err := thisPod("/s", uid); err == nil {
			t.Fatalf("a start with the pod UID %q was accepted", uid)
		}
	}
}
