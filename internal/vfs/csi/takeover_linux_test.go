//go:build linux && (amd64 || arm64)

package csi

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

type groupTransport struct {
	*fakeTransport
	exports, rollbacks, dones int
	exportErr                 error
	onExport                  func()
	rollbackErr               error
	started                   bool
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
	return x.rollbackErr
}
func (x *fakeExport) Done() error { return x.end(&x.t.dones) }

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

type startNote struct{ g *groupTransport }

func (s startNote) Start()         { s.g.mu.Lock(); s.g.started = true; s.g.mu.Unlock() }
func (s startNote) Abandon() error { return nil }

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
		atts[d] = &fakeAtt{path: w.Target}
	}
	return startNote{g}, atts, nil
}

type rebuilt struct {
	deadlines int
	recs      []VolumeRecord
	atts      map[string]transport.Attachment
	p         *NodePlugin
}

func (r *rebuilt) Workspace(ctx context.Context, rec VolumeRecord) (transport.Workspace, error) {
	if _, ok := ctx.Deadline(); ok {
		r.deadlines++
	}
	return transport.Workspace{StateDir: r.p.volDir(rec.ID), Target: rec.Target}, nil
}

func (r *rebuilt) Adopted(recs []VolumeRecord, atts map[string]transport.Attachment) {
	r.recs, r.atts = recs, atts
}

func groupPlugin(t *testing.T) (*NodePlugin, *groupTransport) {
	t.Helper()
	p, f, _ := newPlugin(t)
	g := &groupTransport{fakeTransport: f}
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
	p1.vols["c1"] = &volume{ready: true, rec: &volumeRecord{target: "/c1", attrs: map[string]string{"k": "v"}, ctlDir: "/ctl"}}
	p1.vols["v1"].lay.epoch.Raise(7)
	t.Cleanup(func() {
		p1.unfreeze(p1.owner)
		for _, id := range []string{"v1", "v2"} {
			_ = unpublishVol(p1, id, filepath.Join(p1.StateDir, "t"+id[1:]))
		}
	})
	var refused bool
	g1.onExport = func() {
		_, ok := p1.vols["v1"].lay.epoch.Raise(9)
		refused = !ok
	}
	want, err := p1.records()
	must(t, err)

	sock := filepath.Join(t.TempDir(), "g.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: sock, Net: "unixpacket"})
	must(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	served := make(chan error, 1)
	go func() { served <- p1.TakeoverServer(nil).Serve(t.Context(), ln) }()

	rb := &rebuilt{p: p2}
	taken, err := p2.RequestTakeover(t.Context(), sock, rb)
	if !taken || err != nil {
		t.Fatalf("RequestTakeover = %v, %v", taken, err)
	}
	must(t, <-served)
	if !slices.EqualFunc(rb.recs, want, func(a, b VolumeRecord) bool {
		return a.ID == b.ID && a.Target == b.Target && a.CtlDir == b.CtlDir && a.Epoch == b.Epoch && a.Workspace == b.Workspace
	}) {
		t.Fatalf("the new process rebuilds %+v, the old one served %+v", rb.recs, want)
	}
	if rb.recs[1].Epoch != 7 || rb.recs[2].Epoch != 1 || rb.recs[0].Workspace || rb.recs[0].Attrs["k"] != "v" || len(rb.atts) != 2 {
		t.Fatalf("records %+v, attachments %d", rb.recs, len(rb.atts))
	}
	if !refused || p1.vols["v1"].lay.epoch.Load() != 7 || rb.recs[1].Epoch != 7 {
		t.Fatalf("a rebind during the freeze was accepted (refused %v), or the carried epoch %d differs from the epoch 7 at SERVING", refused, rb.recs[1].Epoch)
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
	x, err := p.exportGroup(t.Context())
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

func TestAReposVolumeAForeignTransportAFailedExportAndAnOversizedPlanEndInAnErrorAndAnUnfrozenPlugin(t *testing.T) {
	t.Parallel()
	p, g := groupPlugin(t)
	p.vols["r"] = &volume{ready: true, repos: &reposMount{}}
	must(t, p.enterCall())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := p.exportGroup(ctx); err == nil || !strings.Contains(err.Error(), "repos volume") || g.exports != 0 {
		t.Fatalf("a repos volume with a call in flight: err %v, exports %d", err, g.exports)
	}
	p.leaveCall()
	delete(p.vols, "r")
	p.vols["big"] = &volume{ready: true, rec: &volumeRecord{target: "/b", attrs: map[string]string{"k": strings.Repeat("x", lower.GroupMetaMax)}}}
	if _, err := p.exportGroup(t.Context()); err == nil || g.exports != 0 {
		t.Fatalf("an oversized plan: err %v, exports %d", err, g.exports)
	}
	delete(p.vols, "big")
	g.exportErr = errors.New("drain failed")
	if _, err := p.exportGroup(t.Context()); err == nil || g.exports != 1 {
		t.Fatalf("a failed export: err %v, exports %d", err, g.exports)
	}
	p.Transport = g.fakeTransport
	if _, err := p.exportGroup(t.Context()); err == nil {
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
		wg.Go(func() { x, err = p.exportGroup(t.Context()) })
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
		wg.Go(func() { _, err = p.exportGroup(t.Context()) })
		wg.Wait()
		if err == nil || time.Since(start) != lower.GroupFreezeWait || g.exports != 1 {
			t.Fatalf("a call that never ended: err %v after %v, exports %d", err, time.Since(start), g.exports)
		}
		p.leaveCall()
		p.vols["b"] = &volume{}
		wg.Go(func() { _, err = p.exportGroup(t.Context()) })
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

	x1, err := p.exportGroup(t.Context())
	must(t, err)
	must(t, x1.Rollback())
	x2, err := p.exportGroup(t.Context())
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
	x, err := p.exportGroup(t.Context())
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
		p.unfreeze(p.owner)
		_ = unpublishVol(p, "v1", filepath.Join(p.StateDir, "t1"))
	})
	x, err := p.exportGroup(t.Context())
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
