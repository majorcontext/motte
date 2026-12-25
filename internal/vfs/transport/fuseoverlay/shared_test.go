//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

// stuckLower is a lower whose mount goes at the first unmount and whose server ends when stuck is false.
type stuckLower struct {
	fakeLower
	stuck, gone *bool
}

func (l stuckLower) unmount(by time.Time) error {
	if !*l.gone {
		if err := l.fakeLower.unmount(by); err != nil {
			return err
		}
		*l.gone = true
	}
	if *l.stuck {
		return syscall.EMFILE
	}
	return nil
}

// Catches a new volume that binds the empty directory of a shared layer whose mount is gone and whose server did not end.
func TestASharedLayerThatDidNotEndTakesNoNewVolume(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	o, err := pathsOf(f.volDir())
	must(t, err)
	tree, err := gitpack.ParseSHA(layerTree)
	must(t, err)
	e := layerEnv{base: fakeLower{f, "lower.", nil}, o: o, by: cleanupLimit()}
	first, err := p.shared.acquire(t.Context(), f, e, tree)
	must(t, err)
	stuck, gone := true, false
	first.sh.lower = stuckLower{first.sh.lower.(fakeLower), &stuck, &gone}
	if err := p.shared.release(e.tel, first, time.Now()); err == nil {
		t.Fatal("the server serves on and the release reported success")
	}
	if _, err := p.shared.acquire(t.Context(), f, e, tree); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("a volume got a shared layer without a mount: %v", err)
	}
	stuck = false
	second, err := p.shared.acquire(t.Context(), f, e, tree)
	must(t, err)
	mounted := func() bool { return len(mountsAt(f.ents)[second.sh.dir]) == 1 }
	if second.sh == first.sh || !mounted() {
		t.Fatalf("the new volume has no mount of its own at %s: %v", second.sh.dir, f.ents)
	}
	must(t, p.shared.release(e.tel, first, time.Now()))
	if p.shared.m[second.sh.key] != second.sh || !mounted() {
		t.Fatal("the retry of the first release ended the mount of the new volume")
	}
}

// hungLower is a lower whose unmount waits, as for a server that hangs.
type hungLower struct {
	fakeLower
	entered, release chan struct{}
}

func (l hungLower) unmount(by time.Time) error {
	close(l.entered)
	<-l.release
	return l.fakeLower.unmount(by)
}

// Catches a shared layer that hangs and holds up the volumes that do not use it, or a volume that cannot give it up.
func TestASharedLayerThatHangsHoldsNoOtherLayer(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	o, err := pathsOf(f.volDir())
	must(t, err)
	tree, err := gitpack.ParseSHA(layerTree)
	must(t, err)
	e := layerEnv{base: fakeLower{f, "lower.", nil}, o: o, by: cleanupLimit()}
	first, err := p.shared.acquire(t.Context(), f, e, tree)
	must(t, err)
	hung := hungLower{first.sh.lower.(fakeLower), make(chan struct{}), make(chan struct{})}
	first.sh.lower = hung
	ended := make(chan error, 2)
	release := func() { ended <- p.shared.release(e.tel, first, time.Now().Add(time.Hour)) }
	go release()
	<-hung.entered
	other := e
	other.cfg.UID = 7
	second, err := p.shared.acquire(t.Context(), f, other, tree)
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.shared.acquire(ctx, f, e, tree); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("a volume that was given up got the layer that hangs: %v", err)
	}
	go release()
	close(hung.release)
	must(t, errors.Join(<-ended, <-ended))
	if len(p.shared.m) != 1 || p.shared.m[second.sh.key] != second.sh {
		t.Fatalf("%d shared layers stay, want the one of the other volume", len(p.shared.m))
	}
}

// hookedCtx is a context that is cancelled in the moment in which a call begins to wait for it.
type hookedCtx struct {
	context.Context
	hook func()
}

func (c hookedCtx) Done() <-chan struct{} {
	c.hook()
	return c.Context.Done()
}

// Catches a shared mount that nobody ends: the other reference goes while a volume that is cancelled still counts.
func TestACancelledVolumeLeavesNoSharedMountWithoutAReference(t *testing.T) {
	t.Parallel()
	for range 20 {
		p, f := layerPlugin(t, "lock v1")
		o, err := pathsOf(f.volDir())
		must(t, err)
		tree, err := gitpack.ParseSHA(layerTree)
		must(t, err)
		e := layerEnv{base: fakeLower{f, "lower.", nil}, o: o, by: cleanupLimit()}
		first, err := p.shared.acquire(t.Context(), f, e, tree)
		must(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		second, err := p.shared.acquire(hookedCtx{ctx, func() {
			cancel()
			must(t, p.shared.release(e.tel, first, time.Now()))
		}}, f, e, tree)
		if err == nil {
			must(t, p.shared.release(e.tel, second, time.Now()))
		}
		if n := countCalls(f, "layer.close"); n != 1 || len(p.shared.m) != 0 {
			t.Fatalf("%d servers of the layer closed and %d entries stay after both volumes went (%v)", n, len(p.shared.m), err)
		}
	}
}
