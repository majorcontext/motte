//go:build linux

package fuseoverlay

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/lower"
)

// Catches a pod that waits for a holder of a private mount that is not its own, and a server that then loses its files
// too early, takes a new mount with it, or is not seen by a takeover.
func TestAServerThatOutlivesItsMountHoldsNoVolume(t *testing.T) {
	t.Parallel()
	for name, failed := range map[string]bool{"unpublish": false, "failed publish": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				p, f := layerPlugin(t, "lock v1")
				f.serverEnd = make(chan struct{})
				runs := func() { f.fail["lower.unmount"], f.fail["layer.unmount"] = lower.ErrServerRuns, lower.ErrServerRuns }
				runs()
				if failed {
					f.fail["mountOverlay"] = syscall.EINVAL
					if publishLayers(p, f) == nil {
						t.Fatal("the publish worked")
					}
					f.att = nil
				} else {
					must(t, publishLayers(p, f))
					must(t, unpublish(p, f))
				}
				for _, dir := range []string{f.volDir(), filepath.Join(f.state, "shared")} {
					if left, _ := os.ReadDir(dir); len(left) != 0 {
						t.Fatalf("a cold start finds %v in %s", left, dir)
					}
				}
				old := p.Retained()
				if len(old) != 3 || !slices.Contains(old, filepath.Join(f.volDir(), "lower")) || closedOnce(t, f.lowers) != 0 || len(f.ents) != 0 {
					t.Fatalf("retained %q, %d closed, mounts %v", old, closedOnce(t, f.lowers), f.ents)
				}
				if _, err := p.ExportLowers(t.Context()); !errors.Is(err, ErrNoExport) || !strings.Contains(err.Error(), old[0]) {
					t.Fatalf("a takeover while servers run: %v", err)
				}
				clear(f.fail)
				must(t, publishLayers(p, f))
				mounts, theirs := slices.Clone(f.ents), f.lowers[:3]
				close(f.serverEnd)
				synctest.Wait()
				if left := p.Retained(); len(left) != 0 || closedOnce(t, theirs) != 3 || closedOnce(t, f.lowers[3:]) != 0 || countCalls(f, "host.close") != 1 || !reflect.DeepEqual(f.ents, mounts) {
					t.Fatalf("retained %q; closed %d old and %d new lowers and %d hosts, want 3, 0 and 1; mounts %v, want %v", left, closedOnce(t, theirs), closedOnce(t, f.lowers[3:]), countCalls(f, "host.close"), f.ents, mounts)
				}
				must(t, unpublish(p, f))
			})
		})
	}
}

func closedOnce(t *testing.T, lowers []*atomic.Int32) (n int) {
	t.Helper()
	for i, l := range lowers {
		if c := l.Load(); c > 1 {
			t.Fatalf("lower %d closed %d times", i, c)
		} else if c == 1 {
			n++
		}
	}
	return n
}

// Catches a publish that could not take its lower away and then forgets it, or closes it under its server.
func TestAFailedPublishKeepsALowerThatItCannotUnmount(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p, f := layerPlugin(t, "lock v1")
		f.serverEnd = make(chan struct{})
		f.fail["mountOverlay"], f.fail["lower.unmount"] = syscall.EINVAL, syscall.EPERM
		if publishLayers(p, f) == nil {
			t.Fatal("the publish worked")
		}
		if left := p.Retained(); len(left) != 1 || left[0] != filepath.Join(f.volDir(), "lower") || f.lowers[0].Load() != 0 || countCalls(f, "host.close") != 0 {
			t.Fatalf("retained %q, lower closed %d times", left, f.lowers[0].Load())
		}
		if _, err := p.ExportLowers(t.Context()); !errors.Is(err, ErrNoExport) {
			t.Fatalf("a takeover while the server runs: %v", err)
		}
		clear(f.fail)
		f.att = nil
		must(t, unpublish(p, f))
		close(f.serverEnd)
		synctest.Wait()
		if left := p.Retained(); len(left) != 0 || len(f.ents) != 0 || closedOnce(t, f.lowers) != len(f.lowers) || countCalls(f, "host.close") != 1 {
			t.Fatalf("retained %q, mounts %v, %d of %d lowers closed", left, f.ents, closedOnce(t, f.lowers), len(f.lowers))
		}
	})
}

// Catches a shared layer that failed to open, whose server nobody sees or ends.
func TestASharedLayerThatFailsToOpenIsKeptUntilItsUnmountWorks(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p, f := layerPlugin(t, "lock v1")
		o, err := pathsOf(f.volDir())
		must(t, err)
		tree, err := gitpack.ParseSHA(layerTree)
		must(t, err)
		e := layerEnv{base: fakeLower{f, "lower.", nil}, o: o, by: cleanupLimit()}
		f.fail["layer.mount"], f.fail["layer.unmount"] = syscall.EIO, syscall.EPERM
		for range 2 {
			if _, err := p.shared.acquire(t.Context(), f, e, tree); err == nil {
				t.Fatal("a volume got a layer that did not mount")
			}
			if left := p.Retained(); len(left) != 1 || len(f.lowers) != 1 || f.lowers[0].Load() != 0 {
				t.Fatalf("retained %q, %d lowers", left, len(f.lowers))
			}
		}
		f.mu.Lock()
		clear(f.fail)
		f.mu.Unlock()
		time.Sleep(lower.UnmountRetry)
		synctest.Wait()
		if left := p.Retained(); len(left) != 0 || len(p.shared.m) != 0 {
			t.Fatalf("no retry of its own: %q", left)
		}
		ref, err := p.shared.acquire(t.Context(), f, e, tree)
		must(t, err)
		if left := p.Retained(); len(left) != 0 || len(f.lowers) != 2 || closedOnce(t, f.lowers) != 1 || f.lowers[1].Load() != 0 {
			t.Fatalf("retained %q, %d lowers", left, len(f.lowers))
		}
		must(t, p.shared.release(e.tel, ref, time.Now()))
	})
}

// Catches a failed publish that waits the whole limit once for each mount that it takes away.
func TestTheCleanupsOfOnePublishShareOneLimit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p, f := layerPlugin(t, "lock v1")
		f.serverEnd = make(chan struct{})
		f.hang = func(by time.Time) error {
			time.Sleep(time.Until(endBy(by)))
			return lower.ErrServerRuns
		}
		f.fail["layer.mount"], f.fail["mountOverlay"] = syscall.EIO, syscall.EINVAL
		start := time.Now()
		if publishLayers(p, f) == nil {
			t.Fatal("the publish worked")
		}
		if d := time.Since(start); d != lower.UnmountWait+lower.UnmountDrain || len(p.Retained()) != 3 {
			t.Fatalf("the publish ended after %s with %q", d, p.Retained())
		}
		close(f.serverEnd)
	})
}

// Catches a volume that waits longer than its limit because another one ends the same shared layer.
func TestTheLimitOfAnUnmountHoldsForASharedLayer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, sh := &sharedMounts{}, &shared{down: make(chan struct{})}
		start := time.Now()
		s.mu.Lock()
		err := s.end(t.Context(), sh, start.Add(lower.UnmountWait))
		s.mu.Unlock()
		if d := time.Since(start); err == nil || d != lower.UnmountWait+lower.UnmountDrain {
			t.Fatalf("the unmount ended after %s: %v", d, err)
		}
	})
}
