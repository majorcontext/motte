//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
)

func (l fakeLower) canExport() error { return l.rec("%scanExport", l.kind) }

func (l fakeLower) export(context.Context) (lowerExport, error) {
	if err := l.rec("%sexport", l.kind); err != nil {
		return nil, err
	}
	return &fakeExport{fakeLower: l}, nil
}

type fakeExport struct {
	fakeLower
	dev *os.File
}

func (x *fakeExport) files() (*os.File, *os.File, error) {
	var err error
	if x.dev, err = os.Open(os.DevNull); err != nil {
		return nil, nil, err
	}
	log, err := os.Open(os.DevNull)
	return x.dev, log, err
}
func (x *fakeExport) state() []byte { return []byte(x.kind) }
func (x *fakeExport) rollback() error {
	_, err := x.dev.Stat()
	_ = x.rec("%sdevclosed=%v", x.kind, err != nil)
	return x.rec("%srollback", x.kind)
}
func (x *fakeExport) done() error { return x.rec("%sdone", x.kind) }

func (l fakeLower) adopt(_ context.Context, in Lower) (heldLower, error) {
	if err := l.rec("%sadopt %s", l.kind, in.Dir); err != nil {
		return nil, err
	}
	fd, err := unix.FcntlInt(in.Dev.Fd(), unix.F_DUPFD_CLOEXEC, 3)
	return fakeHeld{l, os.NewFile(uintptr(fd), "dev")}, err
}

type fakeHeld struct {
	fakeLower
	dev *os.File
}

func (h fakeHeld) start() {
	_ = h.dev.Close()
	_ = h.rec("%sstart", h.kind)
}
func (h fakeHeld) abandon() error {
	_ = h.dev.Close()
	return h.rec("%sabandon", h.kind)
}

func attachTwo(t *testing.T) (*Transport, *fakeMnt, func(string) (transport.Workspace, error)) {
	t.Helper()
	p, f := layerPlugin(t, "lock v1")
	must(t, publishLayers(p, f))
	w2 := f.workspace(testCommit)
	w2.StateDir, w2.Target = filepath.Join(f.state, "vol", "v2"), filepath.Join(f.state, "target2")
	_, err := p.Attach(t.Context(), w2)
	must(t, err)
	ws := map[string]transport.Workspace{f.volDir(): f.workspace(testCommit), w2.StateDir: w2}
	return p, f, func(id string) (transport.Workspace, error) { return ws[id], nil }
}

func countCalls(f *fakeMnt, call string) (n int) {
	for _, c := range f.calls {
		if c == call || strings.HasPrefix(c, call+" ") {
			n++
		}
	}
	return n
}

func TestTwoVolumesMoveWithOneLowerForEachSharedLayerAndTheLastReleaseUnmountsIt(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	if got := len(x.Lowers.Lowers); got != 4 || len(x.Lowers.Volumes) != 2 || len(x.Lowers.Volumes[1].Layers) != 2 {
		t.Fatalf("exported %d lowers for %d volumes, want 2 base lowers and 2 shared lowers", got, len(x.Lowers.Volumes))
	}
	if _, err := a.Attach(t.Context(), transport.Workspace{}); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatal("a frozen transport attached a volume")
	}
	b := &Transport{mnt: f}
	ad, err := b.AdoptLowers(t.Context(), x.Lowers, resolve)
	must(t, err)
	if countCalls(f, "lower.start") != 0 {
		t.Fatal("a lower started before Start")
	}
	ad.Start()
	must(t, x.Done())
	if len(b.shared.m) != 2 || len(a.vols) != 0 {
		t.Fatalf("shared entries %d, old volumes %d", len(b.shared.m), len(a.vols))
	}
	for _, sh := range b.shared.m {
		if sh.n != 2 || len(sh.refs.live()) != 2 {
			t.Errorf("shared %s holds n=%d refs=%d, want 2 and 2", sh.dir, sh.n, len(sh.refs.live()))
		}
	}
	f.calls = nil
	must(t, ad.Attachments[f.volDir()].Detach(t.Context()))
	if n := countCalls(f, "layer.unmount"); n != 0 {
		t.Fatalf("the first release unmounted %d shared layers that the other volume holds", n)
	}
	must(t, ad.Attachments[filepath.Join(f.state, "vol", "v2")].Detach(t.Context()))
	if n := countCalls(f, "layer.unmount"); n != 2 {
		t.Fatalf("the last release unmounted %d shared layers, want 2", n)
	}
}

func TestAnExportRefusesBeforeItDrainsWhenALayerIsStillOpeningOrALowerCannotGo(t *testing.T) {
	t.Parallel()
	for name, arm := range map[string]func(*Transport, *fakeMnt){
		"a layer is still opening": func(p *Transport, _ *fakeMnt) {
			for _, sh := range p.shared.m {
				sh.ready = make(chan struct{})
			}
		},
		"a lower is not in-tree": func(_ *Transport, f *fakeMnt) { f.fail["lower.canExport"] = refuse("not in-tree") },
	} {
		a, f, _ := attachTwo(t)
		arm(a, f)
		f.calls = nil
		if _, err := a.ExportLowers(t.Context()); !errors.Is(err, ErrNoExport) {
			t.Fatalf("%s: error %v, want ErrNoExport", name, err)
		}
		if got := strings.Join(f.calls, ","); strings.Contains(got, "lower.export") || strings.Contains(got, "layer.export") {
			t.Errorf("%s: calls %q drained a lower", name, got)
		}
		if a.frozen {
			t.Errorf("%s: the transport stayed frozen", name)
		}
	}
}

func TestAFailedExportResumesTheLowersThatDrained(t *testing.T) {
	t.Parallel()
	a, f, _ := attachTwo(t)
	f.fail["layer.export"] = errors.New("boom")
	if _, err := a.ExportLowers(t.Context()); err == nil {
		t.Fatal("export succeeded")
	}
	if countCalls(f, "lower.rollback") != 2 || countCalls(f, "lower.devclosed=true") != 2 || a.frozen {
		t.Errorf("rollbacks %d, frozen %v: both base lowers must resume and the transport must serve", countCalls(f, "lower.rollback"), a.frozen)
	}
}

func fdsAndGoroutines(t *testing.T) (int, int) {
	t.Helper()
	ents, err := os.ReadDir("/proc/self/fd")
	must(t, err)
	return len(ents), runtime.NumGoroutine()
}

func TestAnAdoptThatFailsAtALowerNamesItAbandonsTheRestAndLeaksNothing(t *testing.T) {
	a, f, resolve := attachTwo(t)
	fds, gos := fdsAndGoroutines(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	boom := errors.New("boom")
	f.fail["layer.adopt"] = boom
	b := &Transport{mnt: f}
	_, err = b.AdoptLowers(t.Context(), x.Lowers, resolve)
	var ae *AdoptError
	if !errors.As(err, &ae) || !errors.Is(err, boom) || ae.Volume != f.volDir() || ae.Lower == ae.Volume || ae.Shared == "" {
		t.Fatalf("error %v, want an AdoptError that names the volume, the shared lower and its key and wraps the cause", err)
	}
	if len(b.shared.m) != 0 || len(b.vols) != 0 || countCalls(f, "lower.abandon") != 1 || countCalls(f, "lower.start") != 0 {
		t.Errorf("shared %d, volumes %d, abandons %d: a failed adopt must leave nothing", len(b.shared.m), len(b.vols), countCalls(f, "lower.abandon"))
	}
	must(t, x.Rollback())
	if countCalls(f, "layer.devclosed=true") != 2 || countCalls(f, "lower.devclosed=true") != 2 {
		t.Error("Rollback resumed a lower before it closed the descriptors of the export")
	}
	if nfds, ngo := fdsAndGoroutines(t); nfds != fds || ngo != gos {
		t.Errorf("descriptors %d -> %d, goroutines %d -> %d", fds, nfds, gos, ngo)
	}
	if a.frozen {
		t.Error("Rollback left the transport frozen")
	}
}

func TestAnAdoptionIsFencedUntilStartAndInvalidAfterAbandon(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	defer func() { _ = x.Rollback() }()
	b := &Transport{mnt: f}
	ad, err := b.AdoptLowers(t.Context(), x.Lowers, resolve)
	must(t, err)
	defer func() { _ = ad.Abandon() }()
	at := ad.Attachments[f.volDir()]
	if err := at.Detach(t.Context()); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("Detach before Start = %v, want ErrUnavailable", err)
	}
	if _, err := b.ExportLowers(t.Context()); !errors.Is(err, ErrNoExport) {
		t.Fatalf("ExportLowers before Start = %v, want ErrNoExport", err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); ad.Start() }()
	go func() { defer wg.Done(); _ = ad.Abandon() }()
	wg.Wait()
	started := countCalls(f, "lower.start") > 0
	if started == (countCalls(f, "lower.abandon") > 0) {
		t.Fatal("Start and Abandon both ran, or neither did")
	}
	err = at.Detach(t.Context())
	if started && err != nil || !started && !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("started %v: Detach = %v", started, err)
	}
}

func TestADoneTransportAnswersUnavailableAndStopsThePacksOfTheOldVolumes(t *testing.T) {
	t.Parallel()
	a, f, _ := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	stopped := 0
	for _, at := range a.vols {
		at.lay.stopPacks = func() { stopped++ }
	}
	must(t, x.Done())
	if stopped != 2 {
		t.Errorf("Done stopped %d pack services, want 2", stopped)
	}
	w := f.workspace(testCommit)
	_, rerr := a.Release(t.Context(), w)
	if derr := f.att.Detach(t.Context()); !errors.Is(derr, transport.ErrUnavailable) || !errors.Is(rerr, transport.ErrUnavailable) || !errors.Is(a.Remove(t.Context(), w), transport.ErrUnavailable) {
		t.Errorf("Detach %v, Release %v: want ErrUnavailable from each after Done", derr, rerr)
	}
}

func TestAnAdoptRefusesAnUnsoundSetBeforeItOpensAnything(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	defer func() { _ = x.Rollback() }()
	ls := x.Lowers
	cases := map[string]func(Lowers) Lowers{
		"a repeated volume": func(s Lowers) Lowers { s.Volumes = append(s.Volumes, s.Volumes[0]); return s },
		"a lower of no volume": func(s Lowers) Lowers {
			s.Lowers = append(s.Lowers, Lower{ID: "x", Dev: s.Lowers[0].Dev, Log: s.Lowers[0].Log})
			return s
		},
		"a shared lower named other than its key": func(s Lowers) Lowers {
			s.Lowers = slices.Clone(s.Lowers)
			s.Lowers[3].ID = "other"
			return s
		},
	}
	for name, mutate := range cases {
		f.calls = nil
		if _, err := (&Transport{mnt: f}).AdoptLowers(t.Context(), mutate(ls), resolve); err == nil || countCalls(f, "lower.adopt") != 0 {
			t.Errorf("%s: error %v, adopt calls %d", name, err, countCalls(f, "lower.adopt"))
		}
	}
	if _, err := a.AdoptLowers(t.Context(), ls, resolve); err == nil {
		t.Error("a transport that holds the volumes adopted them again")
	}
}

func TestAnExportRefusesAVolumeWhoseOverlayIsNotMountedWithItsOwnUpperAndWorkDirectories(t *testing.T) {
	t.Parallel()
	for name, arm := range map[string]func(*fakeMnt){
		"no overlay": func(f *fakeMnt) {
			f.ents = slices.DeleteFunc(f.ents, func(e mountEntry) bool { return e.FSType == "overlay" })
		},
		"another upper directory": func(f *fakeMnt) {
			for _, e := range f.ents {
				if e.FSType == "overlay" {
					e.Opts["upperdir"] = "/elsewhere"
				}
			}
		},
		"another work directory": func(f *fakeMnt) {
			for _, e := range f.ents {
				if e.FSType == "overlay" {
					e.Opts["workdir"] = "/elsewhere"
				}
			}
		},
	} {
		a, f, _ := attachTwo(t)
		arm(f)
		if _, err := a.ExportLowers(t.Context()); !errors.Is(err, ErrNoExport) {
			t.Errorf("%s: ExportLowers = %v, want ErrNoExport", name, err)
		}
	}
}

func TestEverySharedLowerOpensWithTheStoreOfEveryHolder(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	defer func() { _ = x.Rollback() }()
	var holders []int
	f.onOpen = func(c lower.Config) {
		if r, ok := c.Store.(*refStore); ok {
			holders = append(holders, len(r.live()))
		}
	}
	ad, err := (&Transport{mnt: f}).AdoptLowers(t.Context(), x.Lowers, resolve)
	must(t, err)
	defer func() { _ = ad.Abandon() }()
	if !slices.Equal(holders, []int{2, 2}) {
		t.Errorf("shared lowers opened with %v store references, want 2 each", holders)
	}
}

func TestASharedLowerFollowsTheNodeCacheThatTheWorkspaceFollows(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	defer func() { _ = x.Rollback() }()
	scratch := filepath.Join(f.state, "scratch")
	var got []string
	f.onOpen = func(c lower.Config) {
		if _, ok := c.Store.(*refStore); ok {
			got = append(got, c.CacheScratch)
		}
	}
	follow := func(id string) (transport.Workspace, error) {
		w, err := resolve(id)
		must(t, w.Cache.UseSegmentsFollowing(scratch))
		t.Cleanup(func() { _ = w.Cache.Close() })
		return w, err
	}
	ad, err := (&Transport{mnt: f}).AdoptLowers(t.Context(), x.Lowers, follow)
	must(t, err)
	defer func() { _ = ad.Abandon() }()
	if !slices.Equal(got, []string{scratch, scratch}) {
		t.Errorf("shared lowers follow %v, want the scratch of the workspace cache", got)
	}
}

func TestAnAdoptionHoldsTheWholeTransportAndMakesTheAttachmentsLiveAfterThePacks(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	defer func() { _ = x.Rollback() }()
	b := &Transport{mnt: f}
	ad, err := b.AdoptLowers(t.Context(), x.Lowers, resolve)
	must(t, err)
	w := f.workspace(testCommit)
	_, aerr := b.Attach(t.Context(), w)
	_, rerr := b.Release(t.Context(), w)
	_, xerr := b.ExportLowers(t.Context())
	_, derr := b.AdoptLowers(t.Context(), x.Lowers, resolve)
	if !errors.Is(aerr, transport.ErrUnavailable) || !errors.Is(rerr, transport.ErrUnavailable) || !errors.Is(b.Remove(t.Context(), w), transport.ErrUnavailable) || !errors.Is(xerr, ErrNoExport) || !errors.Is(derr, transport.ErrUnavailable) {
		t.Fatalf("Attach %v, Release %v, ExportLowers %v, AdoptLowers %v: a pending adoption must refuse them all", aerr, rerr, xerr, derr)
	}
	at, seen := ad.atts[0], int32(-1)
	ad.packs = append(ad.packs, func() { seen = at.state.Load() })
	ad.Start()
	if seen != attPending || at.state.Load() != attLive || b.adopting {
		t.Errorf("state during the pack start %d, after Start %d, adopting %v: the attachments go live after the packs", seen, at.state.Load(), b.adopting)
	}
}

func TestAnAdoptRefusesALayerListThatItsRecordDoesNotHold(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	defer func() { _ = x.Rollback() }()
	x.Lowers.Volumes[0].Layers = x.Lowers.Volumes[0].Layers[:1]
	f.calls = nil
	var ae *AdoptError
	if _, err := (&Transport{mnt: f}).AdoptLowers(t.Context(), x.Lowers, resolve); !errors.As(err, &ae) || countCalls(f, "lower.adopt") != 0 {
		t.Fatalf("error %v, adopts %d: a layer list that the volume record does not hold must be refused before any open", err, countCalls(f, "lower.adopt"))
	}
}

func TestAFreshSharedLowerFollowsTheNodeCacheTheWorkspaceFollows(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	w := f.workspace(testCommit)
	scratch := filepath.Join(f.state, "scratch")
	must(t, w.Cache.UseSegmentsFollowing(scratch))
	t.Cleanup(func() { _ = w.Cache.Close() })
	var got []string
	f.onOpen = func(c lower.Config) {
		if _, ok := c.Store.(*refStore); ok {
			got = append(got, c.CacheScratch)
		}
	}
	f.layerEnv = &volattr.LayerEnv{Platform: "linux/amd64/glibc", Mount: "/work/app"}
	w.LayerEnv = f.layerEnv
	if _, err := p.Attach(t.Context(), w); err != nil || !slices.Equal(got, []string{scratch, scratch}) {
		t.Errorf("attach %v, shared lowers follow %v, want the scratch of the workspace cache", err, got)
	}
}

func TestAnAdoptRefusesSharedEdgesThatTheRecordedTreesDoNotSupport(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	defer func() { _ = x.Rollback() }()
	for i := range x.Lowers.Volumes {
		ls := x.Lowers.Volumes[i].Layers
		ls[0].Lower, ls[1].Lower = ls[1].Lower, ls[0].Lower
	}
	f.calls = nil
	if _, err := (&Transport{mnt: f}).AdoptLowers(t.Context(), x.Lowers, resolve); err == nil || countCalls(f, "lower.adopt") != 0 {
		t.Fatalf("error %v, adopts %d: crossed shared edges with unchanged trees must be refused before any open", err, countCalls(f, "lower.adopt"))
	}
}

func TestAnAdoptWhoseContextEndsAfterTheFirstLowerAbandonsItAndAdoptsNoSecond(t *testing.T) {
	t.Parallel()
	a, f, resolve := attachTwo(t)
	x, err := a.ExportLowers(t.Context())
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.after = func(call string) {
		if strings.HasSuffix(strings.Fields(call)[0], ".adopt") {
			cancel()
		}
	}
	b := &Transport{mnt: f}
	if _, err = b.AdoptLowers(ctx, x.Lowers, resolve); !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v, want the cancellation", err)
	}
	adopts := countCalls(f, "lower.adopt") + countCalls(f, "layer.adopt")
	if adopts != 1 || countCalls(f, "lower.abandon")+countCalls(f, "layer.abandon") != 1 || len(b.vols) != 0 {
		t.Fatalf("%d adopts, volumes %d: the first lower must be abandoned and no second adopted", adopts, len(b.vols))
	}
	must(t, x.Rollback())
}

func TestAnAdoptRefusesABaseCommitOrATargetThatTheLocalStateDoesNotHoldBeforeItOpensAnything(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*transport.Workspace){
		"another commit": func(w *transport.Workspace) { w.Base[0] ^= 1 },
		"another target": func(w *transport.Workspace) { w.Target += "x" },
	} {
		t.Run(name, func(t *testing.T) {
			a, f, resolve := attachTwo(t)
			x, err := a.ExportLowers(t.Context())
			must(t, err)
			b := &Transport{mnt: f}
			_, err = b.AdoptLowers(t.Context(), x.Lowers, func(id string) (transport.Workspace, error) {
				w, err := resolve(id)
				change(&w)
				return w, err
			})
			var ae *AdoptError
			if !errors.As(err, &ae) || countCalls(f, "lower.adopt")+countCalls(f, "layer.adopt") != 0 || len(b.vols) != 0 {
				t.Fatalf("error %v, adopts %d: a workspace that the local state does not hold must be refused before any open", err, countCalls(f, "lower.adopt")+countCalls(f, "layer.adopt"))
			}
			must(t, x.Rollback())
		})
	}
}

// Catches an adoption that goes on when a lower, a shared layer or a layer bind has no mount in this namespace: the
// directory is empty there, and a volume that binds it later has an empty layer without an error.
func TestAnAdoptionBringsEveryMountOfTheOldProcessOrNone(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		arm func(f *fakeMnt, shared, layer string)
		ok  bool
	}{
		"every mount":                         {func(*fakeMnt, string, string) {}, true},
		"a shared layer is missing":           {func(f *fakeMnt, shared, _ string) { f.theirs = without(f.theirs, shared) }, false},
		"a layer bind is missing":             {func(f *fakeMnt, _, layer string) { f.theirs = without(f.theirs, layer) }, false},
		"a bind of another layer":             {func(f *fakeMnt, _, layer string) { entryAt(f.theirs, layer).Dev = "0:9" }, false},
		"a shared mount shows a subdirectory": {func(f *fakeMnt, shared, _ string) { entryAt(f.theirs, shared).Root = "/empty" }, false},
		"a layer bind shows a subdirectory":   {func(f *fakeMnt, _, layer string) { entryAt(f.theirs, layer).Root = "/empty" }, false},
		"two mounts at a layer":               {func(f *fakeMnt, _, layer string) { f.theirs = append(f.theirs, *entryAt(f.theirs, layer)) }, false},
		"another mount is here": {func(f *fakeMnt, shared, _ string) {
			f.ents = append(f.ents, mountEntry{Mountpoint: shared, FSType: lowerType, Root: "/", Dev: "0:9"})
		}, false},
		"a copy fails in the middle": {func(f *fakeMnt, _, layer string) {
			f.fail["copy "+strings.Replace(layer, f.state, "S", 1)] = errors.New("boom")
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, f, resolve := attachTwo(t)
			x, err := a.ExportLowers(t.Context())
			must(t, err)
			defer func() { _ = x.Rollback() }()
			layer := x.Lowers.Volumes[0].Layers
			if len(layer) == 0 {
				layer = x.Lowers.Volumes[1].Layers
			}
			f.theirs = slices.Clone(f.ents)
			f.ents = slices.DeleteFunc(f.ents, func(e mountEntry) bool { return e.FSType == lowerType })
			c.arm(f, filepath.Join(f.state, "shared", layer[0].Lower), layer[0].Dir)
			before := len(f.ents)
			b := &Transport{mnt: f, Predecessor: func() (Predecessor, error) { return Predecessor{PID: 1}, nil }}
			ad, err := b.AdoptLowers(t.Context(), x.Lowers, resolve)
			if c.ok {
				must(t, err)
				if len(f.ents) != len(f.theirs) {
					t.Fatalf("this process shows %d mounts, the old one %d", len(f.ents), len(f.theirs))
				}
				must(t, ad.Abandon())
			} else if err == nil || countCalls(f, "lower.adopt") != 0 {
				t.Fatalf("error %v, %d adoptions, want a refusal before any lower is adopted", err, countCalls(f, "lower.adopt"))
			}
			if undone := countCalls(f, "unmount"); name == "a copy fails in the middle" && (undone == 0 || countCalls(f, "copy") != undone+1) {
				t.Fatalf("%d copies and %d unmounts: the copies before the one that failed must go", countCalls(f, "copy"), undone)
			}
			if len(f.ents) != before {
				t.Fatalf("%d mounts stay after the adoption ended, want %d", len(f.ents), before)
			}
		})
	}
}

func without(ents []mountEntry, dir string) []mountEntry {
	return slices.DeleteFunc(ents, func(e mountEntry) bool { return e.Mountpoint == dir })
}

func entryAt(ents []mountEntry, dir string) *mountEntry {
	return &ents[slices.IndexFunc(ents, func(e mountEntry) bool { return e.Mountpoint == dir })]
}
