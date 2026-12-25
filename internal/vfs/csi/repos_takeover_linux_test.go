//go:build linux && (amd64 || arm64)

package csi

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/repos"
	volattr "go.majorcontext.com/motte/volume"
)

// fakeRepos stands for the mount of one repos volume. shared holds what happened to every mount of the test, in
// order.
type fakeRepos struct {
	id                   string
	settleErr, exportErr error
	mu                   *sync.Mutex
	shared               *[]string
	// hang, when set, is the wait of an unmount for the server, which ends with served.
	hang   func(by time.Time) error
	served chan struct{}
}

func (f *fakeRepos) note(s string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	*f.shared = append(*f.shared, s+" "+f.id)
	return nil
}
func (f *fakeRepos) UnmountUnused(by time.Time) error {
	if f.hang != nil {
		return errors.Join(f.hang(by), f.note("unmount"))
	}
	return f.note("unmount")
}
func (f *fakeRepos) WaitEnd()       { <-f.served }
func (f *fakeRepos) Start()         { _ = f.note("start") }
func (f *fakeRepos) Abandon() error { return f.note("abandon") }
func (f *fakeRepos) Settle(context.Context) error {
	_ = f.note("settle")
	return f.settleErr
}
func (f *fakeRepos) Export(context.Context) (reposExport, error) {
	if f.exportErr != nil {
		return nil, f.exportErr
	}
	_ = f.note("export")
	dev, err := os.Open(os.DevNull)
	return &fakeReposExport{f, dev}, err
}

type fakeReposExport struct {
	f   *fakeRepos
	dev *os.File
}

func (x *fakeReposExport) Item() lower.GroupItem {
	return lower.GroupItem{Files: []*os.File{x.dev}, State: []byte("state of " + x.f.id)}
}
func (x *fakeReposExport) Rollback() error { _ = x.dev.Close(); return x.f.note("rollback") }
func (x *fakeReposExport) Done() error     { _ = x.dev.Close(); return x.f.note("done") }

type reposEvents struct {
	mu  sync.Mutex
	all []string
}

func (e *reposEvents) count(s string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(slices.DeleteFunc(slices.Clone(e.all), func(v string) bool { return v != s }))
}

func (e *reposEvents) mount(p *NodePlugin, id, pod string) *fakeRepos {
	rv := volattr.Repos{Workspace: "w1", AttachURL: "https://cp.example/attach"}
	f := &fakeRepos{id: id, mu: &e.mu, shared: &e.all}
	p.Attach = &AttachConfig{}
	if p.reposPods == nil {
		p.reposPods = map[string]string{}
	}
	p.reposPods[pod] = id
	p.vols[id] = &volume{ready: true, repos: &reposMount{fs: repos.New(repos.Config{}), srv: f, pod: pod},
		rec: &volumeRecord{target: "/" + id, attrs: reposAttrs(rv, pod)}}
	return f
}

func reposTakeover(t *testing.T, p1, p2 *NodePlugin) (taken bool, err error, served error) {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "g.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: sock, Net: "unixpacket"})
	must(t, err)
	done := make(chan error, 1)
	go func() { done <- p1.TakeoverServer(nil).Serve(t.Context(), ln) }()
	taken, err = p2.RequestTakeover(t.Context(), sock, "", p2.NewRebuilder())
	if !taken {
		_ = ln.Close()
	}
	served = <-done
	return taken, err, served
}

func reposPair(t *testing.T) (p1, p2 *NodePlugin, g1, g2 *groupTransport, ev *reposEvents) {
	t.Helper()
	p1, g1 = groupPlugin(t)
	p2, g2 = groupPlugin(t)
	p2.StateDir = p1.StateDir
	must(t, publishVol(p1, "v1", "w1", filepath.Join(p1.StateDir, "t1"), "ws"))
	ev = &reposEvents{}
	ev.mount(p1, "r1", "pod-1")
	ev.mount(p1, "r2", "pod-2")
	p2.Attach = &AttachConfig{}
	t.Cleanup(func() {
		thaw(p1)
		_ = unpublishVol(p1, "v1", filepath.Join(p1.StateDir, "t1"))
		if v := p2.vols["v1"]; v != nil {
			v.lay.host.Close()
		}
	})
	return p1, p2, g1, g2, ev
}

func adopter(ev *reposEvents, fail string) adoptReposFunc {
	return func(ctx context.Context, cfg repos.Config, target string, dev *os.File, state []byte) (*repos.FS, movableRepos, error) {
		if _, ok := ctx.Deadline(); !ok {
			return nil, nil, errors.New("the adoption has no deadline")
		}
		id := strings.TrimPrefix(string(state), "state of ")
		if target != "/"+id || dev == nil || id == fail {
			return nil, nil, errors.New("cannot adopt " + id)
		}
		return repos.New(cfg), &fakeRepos{id: "new " + id, mu: &ev.mu, shared: &ev.all}, nil
	}
}

// Catches an unpublish of a repos volume that waits for another holder without a limit, says nothing about the holder, or
// loses the server that runs on.
func TestAReposVolumeWhoseServerRunsOnEndsAndIsRetained(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p, _ := groupPlugin(t)
		var log bytes.Buffer
		p.Logger = slog.New(slog.NewTextHandler(&log, nil))
		p.Holders = func(target string) func() ([]string, error) {
			return func() ([]string, error) { return []string{target + " held"}, nil }
		}
		ev, served := &reposEvents{}, make(chan struct{})
		ev.mount(p, "r1", "pod-1")
		p.vols["r1"].tel.Logger = p.Logger
		f := p.vols["r1"].repos.srv.(*fakeRepos)
		f.served, f.hang = served, func(by time.Time) error {
			time.Sleep(time.Until(by.Add(lower.UnmountDrain)))
			return lower.ErrServerRuns
		}
		start := time.Now()
		must(t, unpublishVol(p, "r1", "/r1"))
		if d := time.Since(start); d != lower.UnmountWait+lower.UnmountDrain || len(p.vols)+len(p.reposPods) != 0 {
			t.Fatalf("the unpublish took %s and left %v %v", d, p.vols, p.reposPods)
		}
		synctest.Wait()
		if !strings.Contains(log.String(), "/r1 held") {
			t.Fatalf("the log names no holder:\n%s", log.String())
		}
		if left := p.Unfinished(); !slices.Equal(left, []string{"/r1"}) {
			t.Fatalf("unfinished %q", left)
		}
		if err := p.brokenVolumes(); err == nil || !strings.Contains(err.Error(), "/r1") {
			t.Fatalf("a takeover while the server runs: %v", err)
		}
		close(served)
		synctest.Wait()
		if left := p.Unfinished(); len(left) != 0 {
			t.Fatalf("unfinished %q after the server ended", left)
		}
		must(t, p.brokenVolumes())
	})
}

// Catches scans of the node that queue behind a slow one, one for each volume.
func TestAReposVolumeDoesNotQueueItsScanBehindTheScanOfAnother(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p, _ := groupPlugin(t)
		var log bytes.Buffer
		p.Logger = slog.New(slog.NewTextHandler(&log, nil))
		slow, scans := make(chan struct{}), 0
		p.Holders = func(string) func() ([]string, error) {
			return func() ([]string, error) { scans++; <-slow; return nil, nil }
		}
		ev := &reposEvents{}
		for _, id := range []string{"r1", "r2"} {
			ev.mount(p, id, "pod of "+id).hang = func(by time.Time) error { time.Sleep(time.Until(by)); return nil }
			p.vols[id].tel.Logger = p.Logger
			must(t, unpublishVol(p, id, "/"+id))
			synctest.Wait()
		}
		if out := log.String(); scans != 1 || strings.Contains(out, "target=/r1") || !strings.Contains(out, "target=/r2") || !strings.Contains(out, errScanRuns.Error()) {
			t.Fatalf("%d scans while one runs, and the log:\n%s", scans, out)
		}
		close(slow)
	})
}

func TestATakeoverCarriesTheReposVolumesWithTheirClaimsAndTheLastPluginUnpublishesThem(t *testing.T) {
	t.Parallel()
	p1, p2, g1, g2, ev := reposPair(t)
	p2.adoptMount = adopter(ev, "")
	g1.onExport = func() { _ = (&fakeRepos{id: "lowers", mu: &ev.mu, shared: &ev.all}).note("export") }
	taken, err, served := reposTakeover(t, p1, p2)
	if !taken || err != nil || served != nil || !g2.started {
		t.Fatalf("taken %v, %v; the old side ended with %v; lowers started %v", taken, err, served, g2.started)
	}
	want := []string{"settle r1", "settle r2", "export r1", "export r2", "export lowers"}
	if got := ev.all[:min(len(want), len(ev.all))]; !slices.Equal(got, want) {
		t.Fatalf("the steps were %v, want %v first", ev.all, want)
	}
	if ev.count("start new r1") != 1 || ev.count("start new r2") != 1 || ev.count("done r1") != 1 || ev.count("done r2") != 1 || ev.count("unmount r1") != 0 {
		t.Fatalf("the steps were %v, want each new mount started once, each old one done once and no unmount", ev.all)
	}
	for _, id := range []string{"r1", "r2"} {
		o, n := p1.vols[id], p2.vols[id]
		if n == nil || !n.ready || n.repos == nil || n.repos.pod != o.repos.pod || n.rec.target != o.rec.target || !maps.Equal(n.rec.attrs, o.rec.attrs) {
			t.Fatalf("the volume %s: new %+v, old %+v", id, n, o)
		}
	}
	if !maps.Equal(p1.reposPods, p2.reposPods) {
		t.Fatalf("the pod claims are %v, want %v", p2.reposPods, p1.reposPods)
	}
	must(t, unpublishVol(p2, "r1", "/r1"))
	if ev.count("unmount new r1") != 1 || p2.vols["r1"] != nil || len(p2.reposPods) != 1 {
		t.Fatalf("after the unpublish: %v, claims %v", ev.all, p2.reposPods)
	}
}

func TestATakeoverThatCannotCarryAReposVolumeLeavesTheOldPluginServingEveryVolume(t *testing.T) {
	t.Parallel()
	broken := errors.New("broken")
	for name, c := range map[string]struct {
		set func(p1, p2 *NodePlugin, ev *reposEvents)
		// repos and lowers count the rollbacks of the first repos volume and of the lowers.
		repos, lowers int
	}{
		"an attach that does not settle": {func(p1, _ *NodePlugin, _ *reposEvents) { p1.vols["r2"].repos.srv.(*fakeRepos).settleErr = broken }, 0, 0},
		"a drain that fails":             {func(p1, _ *NodePlugin, _ *reposEvents) { p1.vols["r2"].repos.srv.(*fakeRepos).exportErr = broken }, 1, 0},
		"a mount of the other server": {func(p1, _ *NodePlugin, _ *reposEvents) {
			p1.vols["r2"].repos.srv = struct{ reposServer }{p1.vols["r2"].repos.srv}
		}, 0, 0},
		"a failed export of the lowers": {func(p1, _ *NodePlugin, _ *reposEvents) { p1.Transport.(*groupTransport).exportErr = broken }, 1, 0},
		"a server that an unpublish leaves during the freeze": {func(p1, _ *NodePlugin, _ *reposEvents) {
			var looks atomic.Int32
			p1.Transport.(*groupTransport).retained = func() []string {
				if looks.Add(1) == 1 {
					return nil
				}
				return []string{"/vol/v9/lower"}
			}
		}, 0, 0},
		"a failed adoption": {func(_, p2 *NodePlugin, ev *reposEvents) { p2.adoptMount = adopter(ev, "r2") }, 1, 1},
		"a failed adoption of the lowers": {func(_, p2 *NodePlugin, _ *reposEvents) {
			p2.Transport.(*groupTransport).adoptErr = broken
		}, 1, 1},
		"a new plugin without an attach key": {func(_, p2 *NodePlugin, _ *reposEvents) { p2.Attach = nil }, 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p1, p2, g1, _, ev := reposPair(t)
			p2.adoptMount = adopter(ev, "")
			c.set(p1, p2, ev)
			if taken, err, _ := reposTakeover(t, p1, p2); taken || err == nil {
				t.Fatalf("taken %v, %v", taken, err)
			}
			if e, r := ev.count("export r1"), ev.count("rollback r1"); e != c.repos || r != c.repos || g1.rollbacks != c.lowers || g1.dones != 0 || ev.count("done r1") != 0 {
				t.Fatalf("steps %v, rollbacks of the lowers %d, want %d and %d rollbacks and no end", ev.all, g1.rollbacks, c.repos, c.lowers)
			}
			if ev.count("abandon new r1") != ev.count("start new r1")+btoi(name == "a failed adoption" || name == "a failed adoption of the lowers") {
				t.Fatalf("steps %v: an adopted mount was not abandoned", ev.all)
			}
			if len(p2.vols) != 0 || len(p2.reposPods) != 0 {
				t.Fatalf("the new plugin keeps %v and %v", p2.vols, p2.reposPods)
			}
			must(t, p1.enterCall())
			p1.leaveCall()
			must(t, unpublishVol(p1, "r1", "/r1"))
			if ev.count("unmount r1") != 1 || p1.reposPods["pod-1"] != "" {
				t.Fatalf("after the abort the old plugin unpublished with %v, claims %v", ev.all, p1.reposPods)
			}
		})
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func TestAReposRecordTheReceiverCannotTrustIsRefused(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	(&reposEvents{}).mount(p, "r1", "pod-1")
	recs, err := p.records()
	must(t, err)
	for name, mod := range map[string]func(*VolumeRecord){
		"relative target":      func(r *VolumeRecord) { r.Target = "t" },
		"no attributes":        func(r *VolumeRecord) { r.Attrs = nil },
		"no pod":               func(r *VolumeRecord) { delete(r.Attrs, volattr.PodUIDAttr) },
		"a file attach url":    func(r *VolumeRecord) { r.Attrs["attach-url"] = "file:///x" },
		"an unknown attribute": func(r *VolumeRecord) { r.Attrs["new-option"] = "x" },
		"a workspace":          func(r *VolumeRecord) { r.Workspace = true },
		"a control directory":  func(r *VolumeRecord) { r.CtlDir = "/x" },
	} {
		r := recs[0]
		r.Attrs = maps.Clone(r.Attrs)
		must(t, p.NewRebuilder().Check(r))
		if mod(&r); p.NewRebuilder().Check(r) == nil {
			t.Errorf("%s: the record was accepted", name)
		}
	}
}
