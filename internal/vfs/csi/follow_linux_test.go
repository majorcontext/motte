//go:build linux && (amd64 || arm64)

package csi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
)

type cacheOwner struct {
	f     *os.File
	gone  chan struct{}
	ended atomic.Bool
	once  sync.Once
}

func ownCache(t *testing.T, p *NodePlugin) *cacheOwner {
	t.Helper()
	seg := filepath.Join(p.StateDir, "cache", "seg")
	must(t, os.MkdirAll(seg, 0o755))
	f, err := os.Open(seg)
	must(t, err)
	must(t, syscall.Flock(int(f.Fd()), syscall.LOCK_EX))
	o := &cacheOwner{f: f, gone: make(chan struct{})}
	t.Cleanup(o.end)
	return o
}

func (o *cacheOwner) end() {
	o.once.Do(func() {
		o.ended.Store(true)
		close(o.gone)
		_ = o.f.Close()
	})
}

func (o *cacheOwner) exited(ctx context.Context) error {
	select {
	case <-o.gone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func listing(t *testing.T, dir string) string {
	t.Helper()
	var names []string
	must(t, filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		names = append(names, p)
		return err
	}))
	return strings.Join(names, "\n")
}

func lockHeld(t *testing.T, p *NodePlugin) bool {
	t.Helper()
	return lockHeldIn(p.StateDir)
}

func lockHeldIn(stateDir string) bool {
	f, err := os.Open(filepath.Join(stateDir, "cache", "seg"))
	if err != nil {
		return false
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return true
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return false
}

func followerPlugin(t *testing.T, o *cacheOwner, p *NodePlugin) chan string {
	t.Helper()
	scratch, err := store.NewFollowerScratch(filepath.Join(p.StateDir, "cache"))
	must(t, err)
	reports := make(chan string, 4)
	p.Follow = &Follow{Scratch: scratch, Exited: o.exited, Report: func(outcome string, _ time.Duration, _ error) { reports <- outcome }}
	return reports
}

type noRebuilder struct{ Rebuilder }

func (noRebuilder) Adopted([]VolumeRecord, map[string]transport.Attachment, map[string]ControlListener) {
}

func holdAndStart(t *testing.T, p *NodePlugin, g *groupTransport) {
	t.Helper()
	must(t, p.holdFollow())
	(&adoptedGroup{ad: startNote{g}, rb: noRebuilder{}, p: p}).Start()
}

func TestATakeoverWithoutVolumesPromotesAndThenServeOwnsTheCacheAndANewPublishOpensIt(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	cache := filepath.Join(p.StateDir, "cache")
	before := listing(t, cache)
	var calls, early atomic.Int32
	swept := make(chan struct{}, 2)
	p.SweepCache = func(dir string) {
		calls.Add(1)
		if !o.ended.Load() || listing(t, dir) != before {
			early.Add(1)
		}
		swept <- struct{}{}
	}
	holdAndStart(t, p, g)
	if !p.following() {
		t.Fatal("a plugin with Follow does not follow")
	}
	o.end()
	if got := <-reports; got != "promoted" {
		t.Fatalf("the promotion ended with %q", got)
	}
	pctx, ended := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { err := p.Serve(pctx, filepath.Join(p.StateDir, "f.sock")); served <- err }()
	select {
	case <-swept:
	case err := <-served:
		t.Fatalf("Serve ended with %v before the sweep", err)
	}
	if calls.Load() != 1 || early.Load() != 0 || p.following() || !lockHeld(t, p) {
		t.Fatalf("the sweep ran %d times, %d before the owner ended or with the node cache changed; following %v; lock held %v", calls.Load(), early.Load(), p.following(), lockHeld(t, p))
	}
	must(t, publishVol(p, "v1", "w1", filepath.Join(p.StateDir, "t1"), "ws"))
	must(t, unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1")))
	ended()
	if err := <-served; err != nil {
		t.Fatalf("Serve ended with %v", err)
	}
	if lockHeld(t, p) {
		t.Fatal("the plugin that owned the cache after the promotion kept the lock when Serve ended")
	}
}

func TestAFollowerOfALiveOwnerWritesNothingEvenForAFreshPublishAndLeavesWhenServeEnds(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	cache := filepath.Join(p.StateDir, "cache")
	var swept atomic.Int32
	p.SweepCache = func(string) { swept.Add(1) }
	holdAndStart(t, p, g)
	hd := p.histDir("gh:o/r")
	must(t, os.MkdirAll(filepath.Join(hd, "staging"), 0o700))
	must(t, os.WriteFile(filepath.Join(hd, "staging", "x"), []byte("s"), 0o600))
	must(t, os.WriteFile(filepath.Join(hd, "r-9.pack"), []byte("p"), 0o600))
	before := listing(t, cache)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, filepath.Join(p.StateDir, "f.sock")) }()
	must(t, publishVol(p, "v1", "w1", filepath.Join(p.StateDir, "t1"), "ws"))
	if _, err := nameOn(ctx, clientTo(t, filepath.Join(p.StateDir, "f.sock"), nil)); err != nil {
		t.Fatal(err)
	}
	must(t, unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1")))
	cancel()
	<-done
	select {
	case got := <-reports:
		t.Fatalf("the promotion reported %q while the owner lives", got)
	default:
	}
	if swept.Load() != 0 || listing(t, cache) != before || !lockHeld(t, p) {
		t.Fatalf("sweeps %d, listing changed %v: a follower of a live owner must write nothing, a fresh publish included", swept.Load(), listing(t, cache) != before)
	}
	if _, err := os.Stat(p.Follow.Scratch); !os.IsNotExist(err) {
		t.Fatalf("the scratch directory of the follower stays: %v", err)
	}
}

func TestARolledBackTakeoverOfAFollowerReleasesTheCacheAndLeavesTheOwnerUntouched(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	o := ownCache(t, p)
	followerPlugin(t, o, p)
	cache := filepath.Join(p.StateDir, "cache")
	before := listing(t, cache)
	ctlDir := filepath.Join(p.StateDir, "ctl", strings.Repeat("b", 32))
	must(t, os.MkdirAll(ctlDir, 0o700))
	attrs := volattr.Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()
	taken, err := p.RequestTakeover(t.Context(), filepath.Join(p.StateDir, "none.sock"), "", p.NewRebuilder())
	if taken {
		t.Fatalf("a takeover without an old process took: %v, %v", taken, err)
	}
	if _, err := os.Stat(p.Follow.Scratch); !os.IsNotExist(err) || p.fol.ref != nil {
		t.Fatalf("after the refused takeover the scratch exists (%v) or the plugin keeps a hold (%v)", err, p.fol.ref != nil)
	}
	must(t, p.holdFollow())
	rb := p.NewRebuilder()
	rb.(*planRebuilder).bindOf = func(string, string) error { return nil }
	ws, err := rb.Workspace(t.Context(), VolumeRecord{ID: "v1", Workspace: true, Target: filepath.Join(p.StateDir, "t1"), Attrs: attrs, CtlDir: ctlDir, Epoch: 1})
	must(t, err)
	if h := ws.Host.(*ctlhost.Host); h.FollowScratch != p.Follow.Scratch {
		t.Fatalf("the rebuilt host follows %q, want %q", h.FollowScratch, p.Follow.Scratch)
	}
	rb.Release()
	if _, err := os.Stat(p.Follow.Scratch); err != nil {
		t.Fatalf("the plugin hold does not keep the scratch directory after the hosts closed: %v", err)
	}
	p.dropFollow()
	if _, err := os.Stat(p.Follow.Scratch); !os.IsNotExist(err) {
		t.Fatalf("the scratch directory stays after the rollback: %v", err)
	}
	cold, _, _ := newPlugin(t)
	cold.StateDir = p.StateDir
	if err := cold.Serve(t.Context(), filepath.Join(p.StateDir, "c.sock")); err == nil || strings.Contains(err.Error(), "follows") {
		t.Fatalf("a cold Serve on the live owner gave %v, want the refusal of a held lock and no follower in the registry", err)
	}
	if listing(t, cache) != before || !lockHeld(t, p) || o.ended.Load() {
		t.Fatalf("the rollback touched the cache of the old owner: listing changed %v", listing(t, cache) != before)
	}
}

func TestAFollowThatCannotBeUsedIsRefusedAndServeNeverOpensAFollowerOfItsOwn(t *testing.T) {
	t.Parallel()
	exited := func(context.Context) error { return nil }
	for name, f := range map[string]*Follow{"no scratch": {Exited: exited}, "relative scratch": {Scratch: "s", Exited: exited}, "no wait": {Scratch: "/tmp/x"}} {
		p, _, _ := newPlugin(t)
		p.Follow = f
		if err := p.Serve(t.Context(), filepath.Join(p.StateDir, "s.sock")); err == nil {
			t.Fatalf("%s: Serve accepted the Follow", name)
		}
		if _, err := p.RequestTakeover(t.Context(), filepath.Join(p.StateDir, "n.sock"), "", p.NewRebuilder()); err == nil {
			t.Fatalf("%s: RequestTakeover accepted the Follow", name)
		}
	}
	p, _, _ := newPlugin(t)
	o := ownCache(t, p)
	followerPlugin(t, o, p)
	if err := p.Serve(t.Context(), filepath.Join(p.StateDir, "s.sock")); err == nil {
		t.Fatal("Serve opened a follower of its own, with no takeover")
	}
}

func TestServeEndsOnlyAfterItsWorkersFinish(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var workers sync.WaitGroup
		workers.Add(1)
		finish, released, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
		go func() { <-finish; workers.Done() }()
		go func() {
			(&NodePlugin{}).endServe(func() {}, &workers, func() { close(released) })
			close(ended)
		}()
		synctest.Wait()
		select {
		case <-released:
			t.Fatal("Serve gave the cache up while its sweep ran")
		default:
		}
		close(finish)
		synctest.Wait()
		<-released
		<-ended
	})
}

func TestServeEndsOnlyAfterAnExportThatBeganIsOver(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := &NodePlugin{}
		must(t, p.beginExport())
		released := make(chan struct{})
		go (func() { p.endServe(func() {}, &sync.WaitGroup{}, func() { close(released) }) })()
		synctest.Wait()
		select {
		case <-released:
			t.Fatal("Serve gave the cache up while a committed Done could still close hosts")
		default:
		}
		p.endExport()
		synctest.Wait()
		<-released
		if err := p.beginExport(); err == nil {
			t.Fatal("an export began after Serve ended")
		}
	})
}

func TestACancelAfterGOStillLetsDoneCloseTheHostsBeforeServeReturns(t *testing.T) {
	t.Parallel()
	e := newEndpointsSampling(t, true)
	e.step(func(s string) {
		if s == "go" {
			e.cancel1()
		}
	})
	taken, err := e.request(e.handoff)
	if !taken || err != nil {
		t.Fatalf("taken %v, err %v", taken, err)
	}
	e.served1Ended(t)
	if e.held.Load() {
		t.Fatal("Serve returned after a cancel between GO and SERVING with live hosts that hold the node cache")
	}
}

func TestAFailedServeAfterAnAdoptionClosesTheAdoptedHostsAndRemovesTheScratch(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	o := ownCache(t, p)
	followerPlugin(t, o, p)
	ctlDir := filepath.Join(p.StateDir, "ctl", strings.Repeat("b", 32))
	must(t, os.MkdirAll(ctlDir, 0o700))
	attrs := volattr.Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()
	must(t, p.holdFollow())
	rb := p.NewRebuilder()
	rb.(*planRebuilder).bindOf = func(string, string) error { return nil }
	rec := VolumeRecord{ID: "v1", Workspace: true, Target: filepath.Join(p.StateDir, "t1"), Attrs: attrs, CtlDir: ctlDir, Epoch: 1}
	ws, err := rb.Workspace(t.Context(), rec)
	must(t, err)
	rb.Adopted([]VolumeRecord{rec}, map[string]transport.Attachment{"v1": &fakeAtt{host: ws.Host}}, nil)
	if err := p.Serve(t.Context(), filepath.Join(p.StateDir, strings.Repeat("s", 120)+".sock")); err == nil {
		t.Fatal("Serve bound a socket path that is too long")
	}
	if _, err := os.Stat(p.Follow.Scratch); !os.IsNotExist(err) {
		t.Fatalf("a Serve that failed after the adoption left the scratch directory, so a host or the hold stays open: %v", err)
	}
}

func TestASecondRequestNeverTouchesTheHoldOfTheFirst(t *testing.T) {
	t.Parallel()
	for _, inFlight := range []bool{true, false} {
		t.Run(fmt.Sprint("in flight ", inFlight), func(t *testing.T) {
			t.Parallel()
			p1, _ := groupPlugin(t)
			p2, _ := groupPlugin(t)
			o := ownCache(t, p2)
			reports := followerPlugin(t, o, p2)
			hs := filepath.Join(p1.StateDir, "g.sock")
			ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: hs, Net: "unixpacket"})
			must(t, err)
			t.Cleanup(func() { _ = ln.Close() })
			srv := p1.TakeoverServer(nil)
			entered, gate := make(chan struct{}), make(chan struct{})
			export := srv.Export
			srv.Export = func(ctx context.Context, l bool) (lower.GroupExport, error) {
				close(entered)
				<-gate
				return export(ctx, l)
			}
			go func() { _ = srv.Serve(t.Context(), ln) }()
			first := make(chan error, 1)
			go func() {
				taken, err := p2.RequestTakeover(t.Context(), hs, "", noRebuilder{p2.NewRebuilder()})
				if err == nil && !taken {
					err = errors.New("not taken")
				}
				first <- err
			}()
			<-entered
			hold := p2.fol.ref
			if !inFlight {
				close(gate)
				must(t, <-first)
			}
			if _, err := p2.RequestTakeover(t.Context(), hs, "", p2.NewRebuilder()); err == nil || p2.fol.ref != hold || hold == nil {
				t.Fatalf("a second request gave %v, and the hold changed: %v", err, p2.fol.ref != hold)
			}
			if inFlight {
				close(gate)
				must(t, <-first)
			}
			o.end()
			if got := <-reports; got != "promoted" {
				t.Fatalf("the promotion ended with %q", got)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- p2.Serve(ctx, filepath.Join(p2.StateDir, "s.sock")) }()
			if _, err := nameOn(ctx, clientTo(t, filepath.Join(p2.StateDir, "s.sock"), nil)); err != nil || !lockHeld(t, p2) {
				t.Fatalf("Serve does not own the cache after the takeover: %v, lock held %v", err, lockHeld(t, p2))
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAPluginWithoutFollowOwnsTheCacheAtServeAndSweepsAtStart(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	started, release := make(chan struct{}), make(chan struct{})
	p.SweepCache = func(string) { close(started); <-release }
	done := make(chan error, 1)
	go func() { done <- p.Serve(t.Context(), filepath.Join(p.StateDir, "s.sock")) }()
	<-started
	if !lockHeld(t, p) || p.following() {
		t.Fatalf("a plugin without Follow holds the lock: %v, follows %v", lockHeld(t, p), p.following())
	}
	close(release)
}

func TestTheOldProcessEndsAfterDoneAndGivesTheNodeCacheUp(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	if !lockHeld(t, e.p1) {
		t.Fatal("the old process does not own the cache before the takeover")
	}
	taken, err := e.request(e.handoff)
	if !taken || err != nil {
		t.Fatalf("taken %v, err %v", taken, err)
	}
	e.served1Ended(t)
	if lockHeld(t, e.p1) {
		t.Fatal("the old process ended its Serve after Done and still holds the node cache")
	}
}

func TestADoneWithoutPassedListenersStopsTheHostsAndLeavesTheirSockets(t *testing.T) {
	t.Parallel()
	p1, _ := groupPlugin(t)
	p2, _ := groupPlugin(t)
	p2.StateDir = p1.StateDir
	must(t, publishVol(p1, "v1", "w1", filepath.Join(p1.StateDir, "t1"), "ws"))
	sock := p1.vols["v1"].lay.host.Sock
	t.Cleanup(func() { thaw(p1); _ = unpublishVol(p1, "v1", filepath.Join(p1.StateDir, "t1")) })
	hs := filepath.Join(p1.StateDir, "g.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: hs, Net: "unixpacket"})
	must(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	served := make(chan error, 1)
	go func() { served <- p1.TakeoverServer(nil).Serve(t.Context(), ln) }()
	inner := p2.NewRebuilder().(*planRebuilder)
	inner.bindOf = func(string, string) error { return nil }
	t.Cleanup(func() {
		for _, v := range p2.vols {
			if v.lay != nil {
				v.lay.host.Close()
			}
		}
	})
	taken, err := p2.RequestTakeover(t.Context(), hs, "", inner)
	if !taken || err != nil {
		t.Fatalf("RequestTakeover = %v, %v", taken, err)
	}
	must(t, <-served)
	if lockHeld(t, p1) || !exists(sock) {
		t.Fatalf("after Done the old host holds the node cache (%v) or lost its socket (%v)", lockHeld(t, p1), !exists(sock))
	}
}

func plantHistory(t *testing.T, p *NodePlugin, repo string) (staging, pack string) {
	t.Helper()
	hd := p.histDir(repo)
	staging, pack = filepath.Join(hd, "staging", "x"), filepath.Join(hd, "r-9.pack")
	must(t, os.MkdirAll(filepath.Dir(staging), 0o700))
	must(t, os.WriteFile(staging, []byte("s"), 0o600))
	must(t, os.WriteFile(pack, []byte("p"), 0o600))
	return staging, pack
}

func publishRepo(p *NodePlugin, id, workspace, repo string) error {
	attrs := volattr.Publication{Workspace: workspace, Epoch: 1, Repo: repo, Commit: testCommit}.Attributes()
	attrs[volattr.PodUIDAttr] = "abc-" + id[1:]
	attrs[volattr.PodNamespaceAttr] = "ws"
	_, err := p.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{VolumeId: id, TargetPath: filepath.Join(p.StateDir, "t"+id), VolumeContext: attrs})
	return err
}

func TestHistoryOpensOnlyAfterThePromotionForRebuiltAndFreshHostsAndNeverForAGoneVolume(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	ready := make(chan struct{})
	p.OnReady = func() { close(ready) }
	stagingR, packR := plantHistory(t, p, "gh:o/r")
	stagingG, _ := plantHistory(t, p, "gh:x/y")
	must(t, p.holdFollow())
	t.Cleanup(p.dropFollow)
	ctlDir := filepath.Join(p.StateDir, "ctl", strings.Repeat("b", 32))
	must(t, os.MkdirAll(ctlDir, 0o700))
	rb := p.NewRebuilder()
	rb.(*planRebuilder).bindOf = func(string, string) error { return nil }
	rec := VolumeRecord{ID: "v1", Workspace: true, Target: filepath.Join(p.StateDir, "t1"), CtlDir: ctlDir, Epoch: 1,
		Attrs: volattr.Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()}
	ws, err := rb.Workspace(t.Context(), rec)
	must(t, err)
	rb.Adopted([]VolumeRecord{rec}, map[string]transport.Attachment{"v1": &fakeAtt{host: ws.Host}}, nil)
	rebuilt := ws.Host.(*ctlhost.Host)
	t.Cleanup(rebuilt.Close)
	must(t, publishRepo(p, "v2", "w2", "gh:o/r"))
	t.Cleanup(func() { _ = unpublishVol(p, "v2", filepath.Join(p.StateDir, "tv2")) })
	fresh := p.vols["v2"].lay.host
	if instanceOn(fresh.Sock) == "" {
		t.Fatal("the control socket of a volume that was published while following does not answer")
	}
	must(t, publishRepo(p, "v3", "w3", "gh:x/y"))
	must(t, unpublishVol(p, "v3", filepath.Join(p.StateDir, "tv3")))
	if rebuilt.Hist != nil || fresh.Hist != nil || !exists(stagingR) || !exists(packR) || !exists(stagingG) {
		t.Fatalf("history opened before the old process ended: rebuilt %v, fresh %v", rebuilt.Hist != nil, fresh.Hist != nil)
	}
	(&adoptedGroup{ad: startNote{g}, rb: noRebuilder{}, p: p}).Start()
	o.end()
	if got := <-reports; got != "promoted" {
		t.Fatalf("the promotion ended with %q", got)
	}
	<-p.readyChan()
	p.fol.mu.Lock()
	finished := p.fol.done
	p.fol.mu.Unlock()
	<-finished
	select {
	case <-ready:
	default:
		t.Fatal("the promotion ended without the ready point callback")
	}
	if rebuilt.Hist == nil || fresh.Hist == nil || exists(stagingR) || exists(packR) {
		t.Fatalf("after the promotion rebuilt has history %v, fresh has %v, and the staging sentinel or the unlisted pack stays", rebuilt.Hist != nil, fresh.Hist != nil)
	}
	if !exists(stagingG) {
		t.Fatal("the history directory of a volume that was unpublished while following was opened")
	}
}

func (p *NodePlugin) stepsAt(stage string, f func()) {
	var once sync.Once
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	if p.fol.onStep == nil {
		p.fol.onStep = map[string]func(){}
	}
	p.fol.onStep[stage] = func() { once.Do(f) }
}

// pauseAt holds the promotion at the first step of the stage until resume; the test goroutine runs what must happen
// meanwhile, because a test helper must not end the test from the goroutine of the promotion.
func (p *NodePlugin) pauseAt(t *testing.T, stage string) (reached <-chan struct{}, resume func()) {
	r, c := make(chan struct{}), make(chan struct{})
	p.stepsAt(stage, func() {
		close(r)
		select {
		case <-c:
		case <-t.Context().Done():
		}
	})
	return r, func() { close(c) }
}

// await waits for ch, and fails at once when the promotion ended without reaching it.
func (p *NodePlugin) await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	p.fol.mu.Lock()
	done := p.fol.done
	p.fol.mu.Unlock()
	select {
	case <-ch:
	case <-done:
		select {
		case <-ch:
		default:
			t.Fatal("the promotion ended before the awaited point")
		}
	}
}

func begin(p *NodePlugin, o *cacheOwner, g *groupTransport) {
	(&adoptedGroup{ad: startNote{g}, rb: noRebuilder{}, p: p}).Start()
	o.end()
}

func finish(t *testing.T, p *NodePlugin, reports chan string) {
	t.Helper()
	p.await(t, p.readyChan())
	if got := <-reports; got != "promoted" {
		t.Fatalf("the promotion ended with %q", got)
	}
}

func promote(t *testing.T, p *NodePlugin, o *cacheOwner, g *groupTransport, reports chan string) {
	t.Helper()
	begin(p, o, g)
	finish(t, p, reports)
}

func TestAnUnpublishBetweenTheSnapshotAndPrepareLeavesTheStateOfTheVolumeAlone(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	must(t, p.holdFollow())
	t.Cleanup(p.dropFollow)
	ctlDir := filepath.Join(p.StateDir, "ctl", strings.Repeat("b", 32))
	must(t, os.MkdirAll(ctlDir, 0o700))
	rb := p.NewRebuilder()
	rb.(*planRebuilder).bindOf = func(string, string) error { return nil }
	rec := VolumeRecord{ID: "v1", Workspace: true, Target: filepath.Join(p.StateDir, "tv1"), CtlDir: ctlDir, Epoch: 1,
		Attrs: volattr.Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()}
	ws, err := rb.Workspace(t.Context(), rec)
	must(t, err)
	rb.Adopted([]VolumeRecord{rec}, map[string]transport.Attachment{"v1": &fakeAtt{host: ws.Host}}, nil)
	old := ws.Host.(*ctlhost.Host)
	t.Cleanup(old.Close)
	reached, resume := p.pauseAt(t, "prepare")
	t.Cleanup(func() { _ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "tv1")) })
	begin(p, o, g)
	p.await(t, reached)
	must(t, unpublishVol(p, "v1", filepath.Join(p.StateDir, "tv1")))
	must(t, publishRepo(p, "v1", "w9", "gh:o/r"))
	resume()
	finish(t, p, reports)
	got, err := os.ReadFile(filepath.Join(p.volDir("v1"), ctlDirFile))
	if err != nil || string(got) != filepath.Base(p.vols["v1"].rec.ctlDir) {
		t.Fatalf("the ctl-dir record of the republished volume is %q (%v), want %q: a step of the retired host wrote it", got, err, filepath.Base(p.vols["v1"].rec.ctlDir))
	}
}

func TestAnUnpublishBetweenTheSnapshotAndTheHistoryOpenOpensNoHistoryForTheGoneVolume(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	staging, _ := plantHistory(t, p, "gh:x/y")
	must(t, p.holdFollow())
	t.Cleanup(p.dropFollow)
	must(t, publishRepo(p, "v2", "w2", "gh:x/y"))
	reached, resume := p.pauseAt(t, "history")
	begin(p, o, g)
	p.await(t, reached)
	must(t, unpublishVol(p, "v2", filepath.Join(p.StateDir, "tv2")))
	resume()
	finish(t, p, reports)
	if !exists(staging) {
		t.Fatal("the history directory of a volume that was unpublished before the open was opened and cleaned")
	}
}

func TestTheListOfFollowedHostsHoldsLiveHostsOnly(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	followerPlugin(t, o, p)
	must(t, p.holdFollow())
	t.Cleanup(p.dropFollow)
	count := func() int { p.fol.mu.Lock(); defer p.fol.mu.Unlock(); return len(p.fol.built) }
	must(t, publishRepo(p, "v1", "w1", "gh:o/r"))
	must(t, publishRepo(p, "v2", "w2", "gh:o/r"))
	t.Cleanup(func() { _ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "tv1")) })
	must(t, unpublishVol(p, "v2", filepath.Join(p.StateDir, "tv2")))
	g.mu.Lock()
	g.fail = errors.New("attach refused")
	g.mu.Unlock()
	if err := publishRepo(p, "v3", "w3", "gh:o/r"); err == nil {
		t.Fatal("a refused attach published")
	}
	ctlDir := filepath.Join(p.StateDir, "ctl", strings.Repeat("b", 32))
	must(t, os.MkdirAll(ctlDir, 0o700))
	rb := p.NewRebuilder()
	rb.(*planRebuilder).bindOf = func(string, string) error { return nil }
	_, err := rb.Workspace(t.Context(), VolumeRecord{ID: "v4", Workspace: true, Target: filepath.Join(p.StateDir, "tv4"), CtlDir: ctlDir, Epoch: 1,
		Attrs: volattr.Publication{Workspace: "w4", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()})
	must(t, err)
	if n := count(); n != 2 {
		t.Fatalf("%d hosts are tracked, want the live volume and the rebuilt host that is not released yet", n)
	}
	rb.Release()
	if n := count(); n != 1 {
		t.Fatalf("%d hosts are tracked after an unpublish, a refused attach and a rollback, want 1", n)
	}
}

func TestATerminalPromotionFailureNeverStartsTheSweepAndServeStillEnds(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	p.Follow.Exited = func(context.Context) error { return errors.New("the proof of the owner is broken") }
	var swept, readied atomic.Int32
	p.OnReady = func() { readied.Add(1) }
	p.SweepCache = func(string) { swept.Add(1) }
	must(t, p.holdFollow())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, filepath.Join(p.StateDir, "f.sock")) }()
	if _, err := nameOn(ctx, clientTo(t, filepath.Join(p.StateDir, "f.sock"), nil)); err != nil {
		t.Fatal(err)
	}
	(&adoptedGroup{ad: startNote{g}, rb: noRebuilder{}, p: p}).Start()
	if got := <-reports; got != "failed" {
		t.Fatalf("the promotion ended with %q", got)
	}
	p.fol.mu.Lock()
	finished := p.fol.done
	p.fol.mu.Unlock()
	<-finished
	select {
	case <-p.readyChan():
		t.Fatal("the plugin that never owned the cache is ready for the sweep")
	default:
	}
	cancel()
	if err := <-done; err != nil || swept.Load() != 0 || readied.Load() != 0 {
		t.Fatalf("Serve ended with %v after %d sweeps and %d ready points", err, swept.Load(), readied.Load())
	}
}

func TestNoHistoryOpensOnceServeBeganToEnd(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	staging, _ := plantHistory(t, p, "gh:o/r")
	must(t, p.holdFollow())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, filepath.Join(p.StateDir, "f.sock")) }()
	if _, err := nameOn(ctx, clientTo(t, filepath.Join(p.StateDir, "f.sock"), nil)); err != nil {
		t.Fatal(err)
	}
	must(t, publishRepo(p, "v1", "w1", "gh:o/r"))
	host := p.vols["v1"].lay.host
	reached, resume := p.pauseAt(t, "history")
	stopped := make(chan struct{})
	p.stepsAt("stopped", func() { close(stopped) })
	begin(p, o, g)
	p.await(t, reached)
	cancel()
	p.await(t, stopped)
	resume()
	if err := <-done; err != nil {
		t.Fatalf("Serve ended with %v", err)
	}
	if got := <-reports; got != "promoted" || host.Hist != nil || !exists(staging) {
		t.Fatalf("a step opened history after Serve began to end: report %q, history %v", got, host.Hist != nil)
	}
}

func TestAFailedDetachLeavesTheHostLiveAndTrackedOnceAndItStillGetsItsSteps(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	plantHistory(t, p, "gh:o/r")
	must(t, p.holdFollow())
	t.Cleanup(p.dropFollow)
	must(t, publishRepo(p, "v1", "w1", "gh:o/r"))
	host := p.vols["v1"].lay.host
	att := p.vols["v1"].lay.att.(*fakeAtt)
	t.Cleanup(func() { att.detach = nil; _ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "tv1")) })
	att.detach = status.Error(codes.Unavailable, "the unmount is busy")
	tracked := func() int { p.fol.mu.Lock(); defer p.fol.mu.Unlock(); return len(p.fol.built) }
	if err := unpublishVol(p, "v1", filepath.Join(p.StateDir, "tv1")); err == nil {
		t.Fatal("a refused detach unpublished")
	}
	must(t, publishRepo(p, "v1", "w1", "gh:o/r"))
	if p.vols["v1"].lay.host != host || tracked() != 1 {
		t.Fatalf("after a failed detach and a republish %d hosts are tracked, or the host changed", tracked())
	}
	reached, resume := p.pauseAt(t, "history")
	begin(p, o, g)
	p.await(t, reached)
	if err := unpublishVol(p, "v1", filepath.Join(p.StateDir, "tv1")); err == nil {
		t.Fatal("a refused detach unpublished")
	}
	resume()
	finish(t, p, reports)
	if host.Hist == nil {
		t.Fatal("a host whose detach failed was retired and got no history")
	}
}

func TestARefusedTakeoverLeavesTheNextAttemptFreeToTrackItsHosts(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	o := ownCache(t, p)
	reports := followerPlugin(t, o, p)
	plantHistory(t, p, "gh:o/r")
	taken, _ := p.RequestTakeover(t.Context(), filepath.Join(p.StateDir, "none.sock"), "", p.NewRebuilder())
	if taken {
		t.Fatal("a takeover without an old process took")
	}
	must(t, p.holdFollow())
	t.Cleanup(p.dropFollow)
	ctlDir := filepath.Join(p.StateDir, "ctl", strings.Repeat("b", 32))
	must(t, os.MkdirAll(ctlDir, 0o700))
	rb := p.NewRebuilder()
	rb.(*planRebuilder).bindOf = func(string, string) error { return nil }
	rec := VolumeRecord{ID: "v1", Workspace: true, Target: filepath.Join(p.StateDir, "t1"), CtlDir: ctlDir, Epoch: 1,
		Attrs: volattr.Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()}
	ws, err := rb.Workspace(t.Context(), rec)
	must(t, err)
	rb.Adopted([]VolumeRecord{rec}, map[string]transport.Attachment{"v1": &fakeAtt{host: ws.Host}}, nil)
	host := ws.Host.(*ctlhost.Host)
	t.Cleanup(host.Close)
	promote(t, p, o, g, reports)
	if host.Hist == nil {
		t.Fatal("a host of the second attempt got no history after a refused first attempt")
	}
}

func TestACancelAfterREADYStillLetsTheTakeoverEndBeforeServeReturns(t *testing.T) {
	t.Parallel()
	e := newEndpointsSampling(t, true)
	e.step(func(s string) {
		if s == "ready" {
			e.cancel1()
		}
	})
	taken, err := e.request(e.handoff)
	if !taken || err != nil {
		t.Fatalf("taken %v, err %v", taken, err)
	}
	e.served1Ended(t)
	if e.held.Load() {
		t.Fatal("Serve returned after a cancel between READY and GO with live hosts that hold the node cache")
	}
}
