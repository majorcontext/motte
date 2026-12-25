//go:build linux && (amd64 || arm64)

package csi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
)

type groupTransport struct {
	retained func() []string
	*fakeTransport
	exports, rollbacks, dones int
	exportErr                 error
	onExport                  func()
	rollbackErr               error
	started                   bool
	adoptErr                  error
	afterAdopt                func()
	abandoned                 int
	rolled                    chan struct{}
}

type fakeExport struct {
	t     *groupTransport
	meta  []byte
	files []*os.File
	ended bool
	// rollbackErr is returned by a Rollback that resumed the lowers.
	rollbackErr error
}

func (x *fakeExport) Meta() []byte { return x.meta }
func (x *fakeExport) Items() []lower.GroupItem {
	var items []lower.GroupItem
	for range 2 {
		f, _ := os.Open(os.DevNull)
		x.files = append(x.files, f)
		items = append(items, lower.GroupItem{Files: []*os.File{f}, State: []byte("s")})
	}
	return items
}
func (x *fakeExport) end(n *int) error {
	x.t.mu.Lock()
	defer x.t.mu.Unlock()
	if x.ended {
		return errors.New("the export has ended")
	}
	x.ended = true
	*n++
	for _, f := range x.files {
		_ = f.Close()
	}
	return nil
}
func (x *fakeExport) Rollback() error {
	if err := x.end(&x.t.rollbacks); err != nil {
		return err
	}
	select {
	case x.t.rolled <- struct{}{}:
	default:
	}
	return x.rollbackErr
}
func (x *fakeExport) Done() error { return x.end(&x.t.dones) }

func (g *groupTransport) Retained() []string {
	if g.retained == nil {
		return nil
	}
	return g.retained()
}

func (g *groupTransport) ExportGroup(context.Context) (lower.GroupExport, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.exports++
	if g.onExport != nil {
		g.onExport()
	}
	if g.exportErr != nil {
		return nil, g.exportErr
	}
	var dirs []string
	for _, w := range g.attach {
		dirs = append(dirs, w.StateDir)
	}
	meta, _ := json.Marshal(dirs)
	return &fakeExport{t: g, meta: meta, rollbackErr: g.rollbackErr}, nil
}

type servedWS struct{ *fakeAtt }

type startNote struct{ g *groupTransport }

func (s startNote) Start()         { s.g.mu.Lock(); s.g.started = true; s.g.mu.Unlock() }
func (s startNote) Abandon() error { s.g.mu.Lock(); s.g.abandoned++; s.g.mu.Unlock(); return nil }

func (g *groupTransport) AdoptGroup(_ context.Context, meta []byte, items []lower.GroupItem, resolve func(string) (transport.Workspace, error)) (lower.Adopted, map[string]transport.Attachment, error) {
	var dirs []string
	if err := json.Unmarshal(meta, &dirs); err != nil || len(items) != 2 {
		return nil, nil, errors.New("bad group")
	}
	atts := map[string]transport.Attachment{}
	for _, d := range dirs {
		w, err := resolve(d)
		if err != nil {
			return nil, nil, err
		}
		a := &fakeAtt{path: w.Target, tree: "new"}
		a.served = &servedWS{a}
		atts[d] = a
	}
	if g.adoptErr != nil {
		return nil, nil, g.adoptErr
	}
	if g.afterAdopt != nil {
		g.afterAdopt()
	}
	return startNote{g}, atts, nil
}

type rebuilt struct {
	Rebuilder
	deadlines int
	recs      []VolumeRecord
	atts      map[string]transport.Attachment
	ctl       map[string]ControlListener
	built     []transport.Workspace
	before    func()
}

func (r *rebuilt) Workspace(ctx context.Context, rec VolumeRecord) (transport.Workspace, error) {
	if _, ok := ctx.Deadline(); ok {
		r.deadlines++
	}
	ws, err := r.Rebuilder.Workspace(ctx, rec)
	r.built = append(r.built, ws)
	return ws, err
}

func (r *rebuilt) Adopted(recs []VolumeRecord, atts map[string]transport.Attachment, ctl map[string]ControlListener) {
	r.recs, r.atts, r.ctl = recs, atts, ctl
	if r.before != nil {
		r.before()
	}
	r.Rebuilder.Adopted(recs, atts, ctl)
}

// thaw releases whatever freeze the plugin holds, for the cleanup of a test whose server may still run.
func thaw(p *NodePlugin) {
	p.mu.Lock()
	tok := p.owner
	p.mu.Unlock()
	p.unfreeze(tok)
}

func groupPlugin(t *testing.T) (*NodePlugin, *groupTransport) {
	t.Helper()
	p, f, _ := newPlugin(t)
	g := &groupTransport{fakeTransport: f, rolled: make(chan struct{}, 8)}
	p.Transport = g
	return p, g
}

func TestAFrozenPluginAnswersAbortedAndAServedTakeoverMovesEveryVolumeWithItsEpoch(t *testing.T) {
	t.Parallel()
	p1, g1 := groupPlugin(t)
	p2, g2 := groupPlugin(t)
	p2.StateDir = p1.StateDir
	must(t, publishVol(p1, "v1", "w1", filepath.Join(p1.StateDir, "t1"), "ws"))
	must(t, publishVol(p1, "v2", "w2", filepath.Join(p1.StateDir, "t2"), "ws"))
	cdir := filepath.Join(p1.StateDir, "ctl", strings.Repeat("a", 32))
	must(t, os.MkdirAll(cdir, 0o700))
	p1.vols["c1"] = &volume{ready: true, rec: &volumeRecord{target: "/c1", attrs: volattr.CtlAttributes("w1"), ctlDir: cdir}}
	p1.vols["v1"].lay.epoch.Raise(7)
	t.Cleanup(func() {
		thaw(p1)
		for _, id := range []string{"v1", "v2"} {
			_ = unpublishVol(p1, id, filepath.Join(p1.StateDir, "t"+id[1:]))
		}
	})
	var refused bool
	g1.onExport = func() {
		_, ok := p1.vols["v1"].lay.epoch.Raise(9)
		refused = !ok
	}
	hd := p1.histDir("gh:o/r")
	must(t, os.MkdirAll(filepath.Join(hd, "staging"), 0o700))
	must(t, os.WriteFile(filepath.Join(hd, "staging", "x"), []byte("s"), 0o600))
	must(t, os.WriteFile(filepath.Join(hd, "r-9.pack"), []byte("p"), 0o600))
	want, err := p1.records()
	must(t, err)

	sock := filepath.Join(t.TempDir(), "g.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: sock, Net: "unixpacket"})
	must(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	served := make(chan error, 1)
	go func() { served <- p1.TakeoverServer(nil).Serve(t.Context(), ln) }()

	inner := p2.NewRebuilder().(*planRebuilder)
	inner.bindOf = func(string, string) error { return nil }
	rb := &rebuilt{Rebuilder: inner}
	t.Cleanup(func() {
		for _, v := range p2.vols {
			if v.lay != nil {
				v.lay.host.Close()
			}
		}
	})
	taken, err := p2.RequestTakeover(t.Context(), sock, "", rb)
	if !taken || err != nil {
		t.Fatalf("RequestTakeover = %v, %v", taken, err)
	}
	must(t, <-served)
	if !slices.EqualFunc(rb.recs, want, func(a, b VolumeRecord) bool {
		return a.ID == b.ID && a.Target == b.Target && a.CtlDir == b.CtlDir && a.Epoch == b.Epoch && a.Workspace == b.Workspace
	}) {
		t.Fatalf("the new process rebuilds %+v, the old one served %+v", rb.recs, want)
	}
	if rb.recs[1].Epoch != 7 || rb.recs[2].Epoch != 1 || rb.recs[0].Workspace || !volattr.IsCtl(rb.recs[0].Attrs) || len(rb.atts) != 2 {
		t.Fatalf("records %+v, attachments %d", rb.recs, len(rb.atts))
	}
	if !refused || p1.vols["v1"].lay.epoch.Load() != 7 || rb.recs[1].Epoch != 7 {
		t.Fatalf("a rebind during the freeze was accepted (refused %v), or the carried epoch %d differs from the epoch 7 at SERVING", refused, rb.recs[1].Epoch)
	}
	for _, id := range []string{"v1", "v2", "c1"} {
		o, n := p1.vols[id], p2.vols[id]
		if n == nil || !n.ready || (n.lay != nil) != (o.lay != nil) || !maps.Equal(n.rec.attrs, o.rec.attrs) || n.rec.target != o.rec.target || n.rec.ctlDir != o.rec.ctlDir {
			t.Fatalf("the volume %s: new %+v, old %+v", id, n, o)
		}
		if o.lay != nil && (n.lay.epoch.Load() != o.lay.epoch.Load() || n.lay.att != rb.atts[id]) {
			t.Fatalf("the volume %s: epoch %d, want %d", id, n.lay.epoch.Load(), o.lay.epoch.Load())
		}
	}
	if !maps.Equal(p2.ctlOwners, p1.ctlOwners) {
		t.Fatalf("control owners %v, want %v", p2.ctlOwners, p1.ctlOwners)
	}
	wantCode(t, publishVol(p2, "v9", "w1", filepath.Join(p2.StateDir, "t9"), "ws"), codes.FailedPrecondition)
	for _, f := range []string{filepath.Join(hd, "staging", "x"), filepath.Join(hd, "r-9.pack")} {
		if !exists(f) {
			t.Fatalf("the takeover removed %s", f)
		}
	}
	for _, id := range []string{"v1", "v2"} {
		if p2.vols[id].lay.host.Hist != nil {
			t.Fatalf("the volume %s opened its history directory", id)
		}
	}
	if rb.deadlines != 2 {
		t.Fatalf("%d of 2 workspaces were built under the deadline of the takeover", rb.deadlines)
	}
	if !g2.started || g1.dones != 1 || g1.rollbacks != 0 {
		t.Fatalf("started %v, dones %d, rollbacks %d", g2.started, g1.dones, g1.rollbacks)
	}
	wantCode(t, publishVol(p1, "v3", "w3", filepath.Join(p1.StateDir, "t3"), "ws"), codes.Aborted)
	if err := publishVol(p2, "v3", "w3", filepath.Join(p2.StateDir, "t3"), "ws"); err != nil {
		t.Fatalf("the new process answers publish with %v", err)
	}
	t.Cleanup(func() { _ = unpublishVol(p2, "v3", filepath.Join(p2.StateDir, "t3")) })
}

func TestARolledBackExportUnfreezesAndAnEpochNeverMovesBackAcrossIt(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	must(t, publishVol(p, "v1", "w1", filepath.Join(p.StateDir, "t1"), "ws"))
	t.Cleanup(func() { _ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1")) })
	p.vols["v1"].lay.epoch.Raise(5)
	x, err := p.exportGroup(t.Context(), false)
	must(t, err)
	var plan takeoverPlan
	must(t, json.Unmarshal(x.Meta(), &plan))
	if plan.Volumes[0].Epoch != 5 {
		t.Fatalf("the plan carries epoch %d, want 5", plan.Volumes[0].Epoch)
	}
	wantCode(t, unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1")), codes.Aborted)
	if _, ok := p.vols["v1"].lay.epoch.Raise(6); ok {
		t.Fatal("a rebind moved the epoch while it was frozen")
	}
	must(t, x.Rollback())
	must(t, p.enterCall())
	p.leaveCall()
	if cur, ok := p.vols["v1"].lay.epoch.Raise(6); !ok || cur != 6 || g.rollbacks != 1 {
		t.Fatalf("epoch after rollback %d (raised %v), rollbacks %d", cur, ok, g.rollbacks)
	}
}

// Catches a refusal that leaves a person without the pod to restart, and one that stops the healthy volumes first.
func TestABrokenVolumeIsNamedAndRefusedBeforeAnythingStops(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	must(t, publishVol(p, "v1", "w1", filepath.Join(p.StateDir, "t1"), "ws"))
	t.Cleanup(func() { _ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1")) })
	p.vols["bad"] = &volume{ready: true, lay: &attached{att: &lostAtt{lost: true}},
		rec: &volumeRecord{target: "/bad", attrs: map[string]string{"workspace": "w2"}}}
	must(t, p.enterCall())
	_, err := p.exportGroup(t.Context(), false)
	p.leaveCall()
	delete(p.vols, "bad")
	if err == nil || !strings.HasSuffix(err.Error(), ": bad (workspace w2, mounted at /bad)") || g.exports != 0 {
		t.Fatalf("the refusal is %v after %d exports", err, g.exports)
	}
}

func TestAReposVolumeOfTheOtherServerAForeignTransportAFailedExportAndAnOversizedPlanEndInAnErrorAndAnUnfrozenPlugin(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	p.vols["r"] = &volume{ready: true, repos: &reposMount{}}
	must(t, p.enterCall())
	if _, err := p.exportGroup(t.Context(), false); err == nil || !strings.Contains(err.Error(), "not served by the in-tree server") || g.exports != 0 {
		t.Fatalf("a repos volume with a call in flight: err %v, exports %d", err, g.exports)
	}
	p.leaveCall()
	delete(p.vols, "r")
	p.vols["big"] = &volume{ready: true, rec: &volumeRecord{target: "/b", attrs: map[string]string{"k": strings.Repeat("x", lower.GroupMetaMax)}}}
	if _, err := p.exportGroup(t.Context(), false); err == nil || g.exports != 0 {
		t.Fatalf("an oversized plan: err %v, exports %d", err, g.exports)
	}
	delete(p.vols, "big")
	g.exportErr = errors.New("drain failed")
	if _, err := p.exportGroup(t.Context(), false); err == nil || g.exports != 1 {
		t.Fatalf("a failed export: err %v, exports %d", err, g.exports)
	}
	p.Transport = g.fakeTransport
	if _, err := p.exportGroup(t.Context(), false); err == nil {
		t.Fatal("a transport that cannot export was exported")
	}
	must(t, p.enterCall())
	p.leaveCall()
}

func TestTheFreezeWaitsForCallsInFlightAndNoLongerThanTheFreezeWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p, g := groupPlugin(t)
		p.vols["a"] = &volume{ready: true, rec: &volumeRecord{target: "/a", ctlDir: "/c"}}
		must(t, p.enterCall())
		var wg sync.WaitGroup
		var err error
		var x lower.GroupExport
		wg.Go(func() { x, err = p.exportGroup(t.Context(), false) })
		synctest.Wait()
		wantCode(t, p.enterCall(), codes.Aborted)
		time.Sleep(3 * time.Second)
		p.leaveCall()
		wg.Wait()
		if err != nil || x == nil {
			t.Fatalf("a call that ended inside the wait: %v", err)
		}
		must(t, x.Rollback())

		must(t, p.enterCall())
		start := time.Now()
		wg.Go(func() { _, err = p.exportGroup(t.Context(), false) })
		wg.Wait()
		if err == nil || time.Since(start) != lower.GroupFreezeWait || g.exports != 1 {
			t.Fatalf("a call that never ended: err %v after %v, exports %d", err, time.Since(start), g.exports)
		}
		p.leaveCall()
		p.vols["b"] = &volume{}
		wg.Go(func() { _, err = p.exportGroup(t.Context(), false) })
		wg.Wait()
		if err == nil || g.exports != 1 {
			t.Fatalf("a volume that was never ready: err %v, exports %d", err, g.exports)
		}
		delete(p.vols, "b")
		must(t, p.enterCall())
	})
}

func TestOnlyTheOwnerOfAFreezeReleasesItAndAStaleRollbackLeavesTheFreezeOfALaterExportAlone(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	t1, err := p.freeze(t.Context())
	must(t, err)
	p.unfreeze(t1)
	t2, err := p.freeze(t.Context())
	must(t, err)
	p.unfreeze(t1)
	wantCode(t, p.enterCall(), codes.Aborted)
	p.unfreeze(t2)
	must(t, p.enterCall())
	p.leaveCall()

	x1, err := p.exportGroup(t.Context(), false)
	must(t, err)
	must(t, x1.Rollback())
	x2, err := p.exportGroup(t.Context(), false)
	must(t, err)
	if err := x1.Rollback(); err == nil {
		t.Fatal("a second Rollback succeeded")
	}
	wantCode(t, p.enterCall(), codes.Aborted)
	must(t, x2.Rollback())
	must(t, p.enterCall())
	if g.rollbacks != 2 {
		t.Fatalf("%d rollbacks, want 2", g.rollbacks)
	}
}

func TestARollbackThatResumedButReportedAnErrorStillReleasesThePluginAndTheEpochs(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	must(t, publishVol(p, "v1", "w1", filepath.Join(p.StateDir, "t1"), "ws"))
	t.Cleanup(func() { _ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1")) })
	g.rollbackErr = errors.New("one lower did not resume")
	x, err := p.exportGroup(t.Context(), false)
	must(t, err)
	if err := x.Rollback(); err == nil || !strings.Contains(err.Error(), "did not resume") {
		t.Fatalf("Rollback = %v, want the error of the transport", err)
	}
	must(t, p.enterCall())
	p.leaveCall()
	if _, ok := p.vols["v1"].lay.epoch.Raise(4); !ok {
		t.Fatal("a rebind is refused after the rollback released the epochs")
	}
}

func TestAfterDoneARollbackIsRefusedAndThePluginAndItsEpochsStayFrozen(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	must(t, publishVol(p, "v1", "w1", filepath.Join(p.StateDir, "t1"), "ws"))
	t.Cleanup(func() {
		thaw(p)
		_ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1"))
	})
	x, err := p.exportGroup(t.Context(), false)
	must(t, err)
	must(t, x.Done())
	if err := x.Rollback(); !errors.Is(err, errExportEnded) {
		t.Fatalf("Rollback after Done = %v", err)
	}
	wantCode(t, p.enterCall(), codes.Aborted)
	if _, ok := p.vols["v1"].lay.epoch.Raise(8); ok {
		t.Fatal("a rebind moved the epoch of a plugin whose export is done")
	}
}

type frozenAtRelease struct {
	Rebuilder
	p      *NodePlugin
	aborts int
}

func (f *frozenAtRelease) Release() {
	if status.Code(f.p.enterCall()) == codes.Aborted {
		f.aborts++
	}
	f.Rebuilder.Release()
}

func TestAnAdoptionThatSucceedsButIsAbandonedBeforeCommitReleasesTheHostsWhilePublishesAreStillAborted(t *testing.T) {
	t.Parallel()
	p1, _ := groupPlugin(t)
	p2, g2 := groupPlugin(t)
	p2.StateDir = p1.StateDir
	must(t, publishVol(p1, "v1", "w1", filepath.Join(p1.StateDir, "t1"), "ws"))
	t.Cleanup(func() { thaw(p1); _ = unpublishVol(p1, "v1", filepath.Join(p1.StateDir, "t1")) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	g2.afterAdopt = cancel
	sock := filepath.Join(t.TempDir(), "g.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: sock, Net: "unixpacket"})
	must(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() { _ = p1.TakeoverServer(nil).Serve(t.Context(), ln) }()
	inner := p2.NewRebuilder().(*planRebuilder)
	closed := 0
	inner.closeHost = func(h *ctlhost.Host) { closed++; h.Close() }
	rb := &frozenAtRelease{Rebuilder: inner, p: p2}
	if taken, err := p2.RequestTakeover(ctx, sock, "", rb); taken || !errors.Is(err, context.Canceled) {
		t.Fatalf("RequestTakeover = %v, %v, want the cancellation", taken, err)
	}
	if g2.abandoned != 1 || rb.aborts != 1 || closed != 1 || len(p2.vols) != 0 || len(p2.ctlOwners) != 0 {
		t.Fatalf("abandoned %d, publishes aborted at release %d, closed %d hosts, volumes %d, owners %d", g2.abandoned, rb.aborts, closed, len(p2.vols), len(p2.ctlOwners))
	}
	must(t, p2.enterCall())
	p2.leaveCall()
	if _, err := lower.RequestGroupTakeover(t.Context(), sock, lower.NewHello(), nil); !errors.Is(err, lower.ErrTakeoverRefused) {
		t.Fatalf("the old side did not serve the next request: %v", err)
	}
	must(t, p1.enterCall())
	p1.leaveCall()
}

func TestARebuiltWorkspaceEqualsThePublishedOneAndAReceiverThatServesVolumesRefusesAPlan(t *testing.T) {
	t.Parallel()
	p1, g1 := groupPlugin(t)
	must(t, publishVol(p1, "v1", "w1", filepath.Join(p1.StateDir, "t1"), "ws"))
	t.Cleanup(func() { _ = unpublishVol(p1, "v1", filepath.Join(p1.StateDir, "t1")) })
	recs, err := p1.records()
	must(t, err)
	rb := p1.NewRebuilder()
	got, err := rb.Workspace(t.Context(), recs[0])
	must(t, err)
	want := g1.attach[0]
	gh, wh := got.Host.(*ctlhost.Host), want.Host.(*ctlhost.Host)
	if got.StateDir != want.StateDir || got.Target != want.Target || got.UID != want.UID || got.GID != want.GID || got.Base != want.Base ||
		!reflect.DeepEqual(got.LayerEnv, want.LayerEnv) || !reflect.DeepEqual(got.Telemetry.Corr, want.Telemetry.Corr) ||
		gh.Sock != wh.Sock || gh.UID != wh.UID || gh.Segments != wh.Segments || gh.Hist != nil {
		t.Fatalf("rebuilt %+v, published %+v", got, want)
	}
	rb.Release()
	if taken, err := p1.RequestTakeover(t.Context(), filepath.Join(t.TempDir(), "none.sock"), "", rb); taken || err == nil {
		t.Fatalf("a plugin that serves a volume took over: %v, %v", taken, err)
	}
	if _, err := rb.Workspace(t.Context(), recs[0]); err == nil {
		t.Fatal("a rebuilder built after its attempt ended")
	}
}

func TestARecordTheReceiverCannotTrustIsRefusedBeforeAnythingIsAdopted(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	must(t, publishVol(p, "v1", "w1", filepath.Join(p.StateDir, "t1"), "ws"))
	t.Cleanup(func() { _ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1")) })
	recs, err := p.records()
	must(t, err)
	good := recs[0]
	ctlRoot := filepath.Join(p.StateDir, "ctl")
	must(t, os.Symlink(good.CtlDir, filepath.Join(ctlRoot, strings.Repeat("b", 32))))
	file := filepath.Join(ctlRoot, strings.Repeat("c", 32))
	must(t, os.WriteFile(file, nil, 0o600))
	ctlRec := VolumeRecord{ID: "c1", Target: "/c1", CtlDir: good.CtlDir, Attrs: volattr.CtlAttributes("w1")}
	cases := map[string]VolumeRecord{
		"relative target":  func() VolumeRecord { r := good; r.Target = "t"; return r }(),
		"outside the root": func() VolumeRecord { r := good; r.CtlDir = "/tmp/" + strings.Repeat("a", 32); return r }(),
		"not canonical":    func() VolumeRecord { r := good; r.CtlDir = ctlRoot + "/../ctl/" + filepath.Base(good.CtlDir); return r }(),
		"a symbolic link":  func() VolumeRecord { r := good; r.CtlDir = filepath.Join(ctlRoot, strings.Repeat("b", 32)); return r }(),
		"a file":           func() VolumeRecord { r := good; r.CtlDir = file; return r }(),
		"no attributes":    func() VolumeRecord { r := good; r.Attrs = nil; return r }(),
		"no epoch":         func() VolumeRecord { r := good; r.Epoch = 0; return r }(),
		"a bad commit": func() VolumeRecord {
			r := good
			r.Attrs = map[string]string{"workspace": "w1", "repo": "r", "commit": "x"}
			return r
		}(),
		"an unknown attribute": func() VolumeRecord {
			r := good
			r.Attrs = maps.Clone(r.Attrs)
			r.Attrs["new-option"] = "x"
			return r
		}(),
		"control, no bind": ctlRec,
		"control, odd attrs": func() VolumeRecord {
			r := ctlRec
			r.Attrs = map[string]string{"volume": "ctl", "workspace": "w1", "x": "y"}
			return r
		}(),
		"control, nil attrs":   func() VolumeRecord { r := ctlRec; r.Attrs = nil; return r }(),
		"control, bad ctl dir": func() VolumeRecord { r := ctlRec; r.CtlDir = "/ctl"; return r }(),
	}
	for name, rec := range cases {
		rb := p.NewRebuilder().(*planRebuilder)
		rb.bindOf = func(string, string) error {
			if name == "control, no bind" {
				return errors.New("not bound")
			}
			return nil
		}
		if err := rb.Check(rec); err == nil {
			t.Errorf("%s: the record was accepted", name)
		}
		if _, err := rb.Workspace(t.Context(), rec); rec.Workspace && err == nil {
			t.Errorf("%s: a workspace was built", name)
		}
	}
	rb := p.NewRebuilder().(*planRebuilder)
	rb.bindOf = func(string, string) error { return nil }
	must(t, rb.Check(good))
	must(t, rb.Check(ctlRec))
}

func TestARebuiltHostOpensNoHistoryBeforeTheNewProcessOwnsTheVolumeAndALayerEnvSurvivesAsSent(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	big := strings.Repeat("<", 800)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	must(t, enc.Encode(map[string]any{"platform": "linux", "mount": "/w", "tools": map[string]string{"k": big}}))
	raw := bytes.TrimSpace(buf.Bytes())
	if len(raw) >= 4<<10 || len(strings.ReplaceAll(string(raw), "<", `\u003c`)) <= 4<<10 {
		t.Fatalf("the fixture must fit as sent (%d bytes) and not after a re-encode", len(raw))
	}
	attrs := volattr.Publication{Workspace: "w1", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()
	attrs[volattr.PodUIDAttr], attrs[volattr.PodNamespaceAttr], attrs["layer-env"] = "abc-123", "ws", string(raw)
	_, err := p.NodePublishVolume(t.Context(), &csi.NodePublishVolumeRequest{VolumeId: "v1", TargetPath: filepath.Join(p.StateDir, "t1"), VolumeContext: attrs})
	must(t, err)
	t.Cleanup(func() { _ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1")) })
	recs, err := p.records()
	must(t, err)
	if recs[0].Attrs["layer-env"] != string(raw) {
		t.Fatal("the record re-encoded the layer-env attribute")
	}
	hd := p.histDir("gh:o/r")
	must(t, os.MkdirAll(filepath.Join(hd, "staging"), 0o700))
	must(t, os.WriteFile(filepath.Join(hd, "staging", "x"), []byte("s"), 0o600))
	must(t, os.WriteFile(filepath.Join(hd, "r-9.pack"), []byte("p"), 0o600))
	rb := p.NewRebuilder().(*planRebuilder)
	ws, err := rb.Workspace(t.Context(), recs[0])
	must(t, err)
	if ws.LayerEnv == nil || ws.LayerEnv.Tools["k"] != big || ws.Host.(*ctlhost.Host).Hist != nil {
		t.Fatalf("layer env %v, history opened %v", ws.LayerEnv != nil, ws.Host.(*ctlhost.Host).Hist != nil)
	}
	for _, f := range []string{filepath.Join(hd, "staging", "x"), filepath.Join(hd, "r-9.pack")} {
		if !exists(f) {
			t.Fatalf("building the workspace removed %s", f)
		}
	}
	rb.Release()
	_ = g
}

func TestAControlBindMustBeTheVisibleMountOfTheControlDirectory(t *testing.T) {
	t.Parallel()
	dir := "/state/ctl/" + strings.Repeat("a", 32)
	mi := func(rows ...string) string { return strings.Join(rows, "\n") + "\n" }
	fs := "10 1 8:1 / /state rw - ext4 /dev/sda1 rw"
	bind := "20 10 8:1 /ctl/" + strings.Repeat("a", 32) + " /pod/c1 rw - ext4 /dev/sda1 rw"
	cases := map[string]struct {
		text string
		ok   bool
	}{
		"the matching bind":                {mi(fs, bind), true},
		"a bind of a sibling":              {mi(fs, "20 10 8:1 /ctl/"+strings.Repeat("b", 32)+" /pod/c1 rw - ext4 /dev/sda1 rw"), false},
		"another file system":              {mi(fs, "20 10 8:2 /ctl/"+strings.Repeat("a", 32)+" /pod/c1 rw - ext4 /dev/sdb1 rw"), false},
		"a tmpfs at the target":            {mi(fs, "20 1 0:30 / /pod/c1 rw - tmpfs tmpfs rw"), false},
		"no mount":                         {mi(fs), false},
		"a stranger over the bind":         {mi(fs, bind, "30 20 0:30 / /pod/c1 rw - tmpfs tmpfs rw"), false},
		"the bind over a stranger":         {mi(fs, "15 1 0:30 / /pod/c1 rw - tmpfs tmpfs rw", "20 15 8:1 /ctl/"+strings.Repeat("a", 32)+" /pod/c1 rw - ext4 /dev/sda1 rw"), true},
		"two unrelated mounts at the same": {mi(fs, bind, "21 10 8:1 /ctl/"+strings.Repeat("a", 32)+" /pod/c1 rw - ext4 /dev/sda1 rw"), false},
	}
	for name, c := range cases {
		if err := bindOfRows(c.text, "/pod/c1", dir, "8:1"); (err == nil) != c.ok {
			t.Errorf("%s: %v, want ok=%v", name, err, c.ok)
		}
	}
}

func TestALinkInTheControlRootIsRefused(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	real := filepath.Join(t.TempDir(), "real")
	name := strings.Repeat("d", 32)
	must(t, os.MkdirAll(filepath.Join(real, name), 0o700))
	must(t, os.Symlink(real, filepath.Join(p.StateDir, "ctl")))
	rb := p.NewRebuilder().(*planRebuilder)
	rb.bindOf = func(string, string) error { return nil }
	rec := VolumeRecord{ID: "c1", Target: "/c1", CtlDir: filepath.Join(p.StateDir, "ctl", name), Attrs: volattr.CtlAttributes("w1")}
	if err := rb.Check(rec); err == nil {
		t.Fatal("a control root that is a link was accepted")
	}
}

type endingAtt struct{ *fakeAtt }

func (endingAtt) Ending() bool { return true }

// Catches a publish that reports a volume as mounted after an unpublish took the mount away and failed.
func TestAVolumeWhoseUnpublishIsUnfinishedServesNothing(t *testing.T) {
	t.Parallel()
	p, _, target := newPlugin(t)
	must(t, publishVol(p, "v1", "w1", target, "ws"))
	if left := p.Unfinished(); len(left) != 0 {
		t.Fatalf("a served volume counts as unfinished: %q", left)
	}
	v := p.vols["v1"]
	v.lay.att = endingAtt{v.lay.att.(*fakeAtt)}
	wantCode(t, publishVol(p, "v1", "w1", target, "ws"), codes.Aborted)
	if left := p.Unfinished(); !slices.Equal(left, []string{p.volDir("v1")}) {
		t.Fatalf("unfinished %q", left)
	}
	if err := p.brokenVolumes(); err == nil || !strings.Contains(err.Error(), p.volDir("v1")) {
		t.Fatalf("a takeover that would lose the teardown: %v", err)
	}
	must(t, unpublishVol(p, "v1", target))
	must(t, p.brokenVolumes())
}
