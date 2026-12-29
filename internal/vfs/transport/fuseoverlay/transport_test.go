//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
)

const (
	testCommit = "0123456789abcdef0123456789abcdef01234567"
	otherSHA   = "fedcba9876543210fedcba9876543210fedcba98"
)

// fakeMnt records every privileged step of the plugin and keeps a mountinfo that follows the mounts it made.
type fakeMnt struct {
	// serverEnd ends the servers whose unmount answered lower.ErrServerRuns.
	serverEnd chan struct{}
	// hang, when set, takes the place of the wait of each unmount of a lower for its server.
	hang       func(by time.Time) error
	lowers     []*atomic.Int32
	mu         sync.Mutex
	gate       func(path string)
	after      func(call string)
	t          *testing.T
	state, tgt string
	calls      []string
	ents       []mountEntry
	fail       map[string]error
	cfg        lower.Config
	baseAtMnt  string
	files      map[string][]byte
	rows       map[string]layerrow.Row
	lookup     func(ctx context.Context, key string) error
	opened     []string
	baseErr    error
	packs      ctl.LayerPacker
	layerEnv   *volattr.LayerEnv
	att        transport.Attachment
	onOpen     func(lower.Config)
	theirs     []mountEntry
}

func (f *fakeMnt) rec(format string, a ...any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := strings.NewReplacer(f.tgt, "T", f.state, "S").Replace(fmt.Sprintf(format, a...))
	f.calls = append(f.calls, s)
	if f.after != nil {
		f.after(s)
	}
	if err, ok := f.fail[s]; ok {
		return err
	}
	return f.fail[strings.Fields(s)[0]]
}

func (f *fakeMnt) probe(string) error { return f.rec("probe") }
func (f *fakeMnt) mounts() ([]mountEntry, error) {
	err := f.rec("mounts")
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.ents), err
}
func (f *fakeMnt) openLower(_ context.Context, cfg lower.Config) (lowerLayer, error) {
	if f.onOpen != nil {
		f.onOpen(cfg)
	}
	if cfg.Tree != (gitpack.SHA{}) {
		f.opened = append(f.opened, cfg.Tree.String())
		return f.newLower("layer."), f.rec("layer.open")
	}
	f.cfg = cfg
	return f.newLower("lower."), f.rec("openLower")
}

func (f *fakeMnt) layerRow(ctx context.Context, _ lower.Config, key string) (layerrow.Row, error) {
	if f.lookup != nil {
		if err := f.lookup(ctx, key); err != nil {
			return layerrow.Row{}, err
		}
	}
	if row, ok := f.rows[key]; ok {
		return row, nil
	}
	return layerrow.Row{}, layerrow.ErrNotFound
}
func (f *fakeMnt) layersByBase(ctx context.Context, _ lower.Config, base string) ([]layerrow.Row, error) {
	if f.lookup != nil {
		if err := f.lookup(ctx, base); err != nil {
			return nil, err
		}
	}
	var out []layerrow.Row
	for key, row := range f.rows {
		if row.Base == base {
			row.Key = key
			out = append(out, row)
		}
	}
	slices.SortFunc(out, func(a, b layerrow.Row) int { return strings.Compare(a.Key, b.Key) })
	return out, f.baseErr
}
func (f *fakeMnt) ownMounts() ([]mountEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.ents), nil
}
func (f *fakeMnt) mountsOf(int) ([]mountEntry, error) { return slices.Clone(f.theirs), nil }
func (f *fakeMnt) copyMounts(_ Predecessor, dirs []string) (attached []string, err error) {
	for _, dir := range dirs {
		if err := f.rec("copy %s", dir); err != nil {
			return attached, err
		}
		f.ents = append(f.ents, f.theirs[slices.IndexFunc(f.theirs, func(e mountEntry) bool { return e.Mountpoint == dir })])
		attached = append(attached, dir)
	}
	return attached, nil
}
func (f *fakeMnt) mountOverlay(target, opts string) error {
	b, _ := os.ReadFile(filepath.Join(filepath.Dir(f.cfg.UpperDir), "base"))
	f.baseAtMnt = string(b)
	err := f.rec("mountOverlay %s %s", target, opts)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		f.ents = append(f.ents, mountEntry{Mountpoint: target, FSType: "overlay", Opts: map[string]string{"upperdir": f.cfg.UpperDir, "workdir": filepath.Join(filepath.Dir(f.cfg.UpperDir), "work")}})
	}
	return err
}
func (f *fakeMnt) bindReadOnly(src, dst string) error {
	err := f.rec("bind %s %s", src, dst)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		f.ents = append(f.ents, mountEntry{Mountpoint: dst, FSType: "fuse.motte-vfs", Root: "/", Opts: map[string]string{"bind": "1"}})
	}
	return err
}
func (f *fakeMnt) unmount(path string, flags int) error {
	if f.gate != nil {
		f.gate(path)
	}
	if err := f.rec("unmount %s %d", path, flags); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n := len(f.ents)
	f.ents = slices.DeleteFunc(f.ents, func(e mountEntry) bool { return e.Mountpoint == path })
	if len(f.ents) == n {
		return syscall.EINVAL
	}
	return nil
}

type fakeLower struct {
	*fakeMnt
	kind   string
	closed *atomic.Int32
}

func (f *fakeMnt) newLower(kind string) fakeLower {
	l := fakeLower{f, kind, &atomic.Int32{}}
	f.lowers = append(f.lowers, l.closed)
	return l
}

func (l fakeLower) readFile(_ context.Context, name string) ([]byte, error) {
	if b, ok := l.files[name]; ok {
		return b, nil
	}
	return nil, os.ErrNotExist
}

func (l fakeLower) workspace() ctl.Workspace { return nil }

func (l fakeLower) time() time.Time { return time.Unix(7, 0) }

func (l fakeLower) mount(_ context.Context, dir string) error {
	err := l.rec("%smount", l.kind)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err == nil {
		l.ents = append(l.ents, mountEntry{Mountpoint: dir, FSType: "fuse.motte-vfs", Root: "/"})
	}
	return err
}

func (l fakeLower) unmount(by time.Time) error {
	err := l.rec("%sunmount", l.kind)
	if l.hang != nil {
		err = l.hang(by)
	}
	if err != nil && !errors.Is(err, lower.ErrServerRuns) {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ents = slices.DeleteFunc(l.ents, func(e mountEntry) bool {
		_, bind := e.Opts["bind"]
		return e.FSType == "fuse.motte-vfs" && !bind && (l.kind == "layer.") == (filepath.Base(filepath.Dir(e.Mountpoint)) == "shared")
	})
	return err
}

func (l fakeLower) waitEnd() { <-l.serverEnd }

func (l fakeLower) lost() bool { return false }

func (l fakeLower) close() {
	_ = l.rec("%sclose", l.kind)
	if l.closed != nil {
		l.closed.Add(1)
	}
}

func newTransport(t *testing.T) (*Transport, *fakeMnt) {
	t.Helper()
	state, err := os.MkdirTemp("", "ov")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(state) })
	f := &fakeMnt{t: t, state: state, tgt: filepath.Join(state, "target"), fail: map[string]error{}}
	return &Transport{mnt: f}, f
}

func (f *fakeMnt) volDir() string { return filepath.Join(f.state, "vol", "v1") }

type fakeHost struct{ f *fakeMnt }

func (h *fakeHost) Prepare() error              { return h.f.rec("host.prepare") }
func (h *fakeHost) Open() error                 { return h.f.rec("host.open") }
func (h *fakeHost) Listen() error               { return h.f.rec("host.listen") }
func (h *fakeHost) Serve(ctl.Workspace)         { _ = h.f.rec("host.serve") }
func (h *fakeHost) SetLayers(p ctl.LayerPacker) { h.f.packs = p }
func (h *fakeHost) Stop()                       { _ = h.f.rec("host.stop") }
func (h *fakeHost) Close()                      { _ = h.f.rec("host.close") }

func (f *fakeMnt) workspace(commit string) transport.Workspace {
	base, _ := gitpack.ParseSHA(commit)
	return transport.Workspace{
		Cache: store.NewCache(&store.HTTPStore{}, filepath.Join(f.state, "cache")), Base: base,
		StateDir: f.volDir(), Target: f.tgt, UID: uint32(os.Getuid()), GID: uint32(os.Getgid()),
		LayerEnv: f.layerEnv, Host: &fakeHost{f: f},
	}
}

func publish(p *Transport, f *fakeMnt, commit string) error {
	att, err := p.Attach(context.Background(), f.workspace(commit))
	f.att = att
	return err
}

// unpublish does what the host does: it detaches an attachment that it holds, releases the state that a dead process
// left otherwise, and removes the state.
func unpublish(p *Transport, f *fakeMnt) error {
	ctx := context.Background()
	if f.att != nil {
		if err := f.att.Detach(ctx); err != nil {
			return err
		}
		f.att = nil
	} else if _, err := p.Release(ctx, f.workspace(testCommit)); err != nil {
		return err
	}
	return p.Remove(ctx, f.workspace(testCommit))
}

func wantCalls(t *testing.T, f *fakeMnt, want ...string) {
	t.Helper()
	if got := withoutHost(f.calls); !reflect.DeepEqual(got, want) {
		t.Fatalf("calls:\n got %q\nwant %q", got, want)
	}
	f.calls = nil
}

func withoutHost(calls []string) []string {
	return slices.DeleteFunc(slices.Clone(calls), func(c string) bool { return strings.HasPrefix(c, "host.") })
}

func wantKind(t *testing.T, err error, kind error) {
	t.Helper()
	switch {
	case err == nil:
		t.Fatal("no error")
	case kind == nil:
		for _, k := range []error{transport.ErrInvalid, transport.ErrPrecondition, transport.ErrUnavailable, transport.ErrDenied} {
			if errors.Is(err, k) {
				t.Fatalf("error %v has the kind %v, want none", err, k)
			}
		}
	case !errors.Is(err, kind):
		t.Fatalf("error %v, want the kind %v", err, kind)
	}
}

func exists(path string) bool { _, err := os.Lstat(path); return err == nil }

func TestOverlayPublishAndUnpublishOrder(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	if err := publish(p, f, testCommit); err != nil {
		t.Fatal(err)
	}
	opts := "lowerdir=S/vol/v1/lower,upperdir=S/vol/v1/upper,workdir=S/vol/v1/work,redirect_dir=on,metacopy=on,index=off,xino=off,nfs_export=off"
	wantCalls(t, f, "mounts", "probe", "openLower", "lower.mount", "mountOverlay T "+opts)
	if f.baseAtMnt != testCommit || f.cfg.UpperDir != filepath.Join(f.volDir(), "upper") {
		t.Fatalf("base at overlay mount = %q, upper = %q", f.baseAtMnt, f.cfg.UpperDir)
	}
	if err := unpublish(p, f); err != nil {
		t.Fatal(err)
	}
	wantCalls(t, f, "unmount T 0", "mounts", "lower.unmount", "lower.close")
	if exists(f.volDir()) {
		t.Fatal("unpublish left the volume")
	}
}

func TestOverlayPublishFailureUndoesInReverse(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		fail  string
		kind  error
		undo  []string
		edits bool
	}{
		{"probe", transport.ErrPrecondition, nil, false},
		{"openLower", nil, nil, false},
		{"lower.mount", nil, []string{"lower.unmount", "lower.close"}, false},
		{"mountOverlay", nil, []string{"lower.unmount", "lower.close"}, false},
		{"mountOverlay", transport.ErrUnavailable, []string{"lower.unmount", "lower.close"}, true},
	} {
		t.Run(fmt.Sprint(c.fail, c.edits), func(t *testing.T) {
			p, f := newTransport(t)
			if c.edits {
				must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper"), 0o755))
				must(t, os.WriteFile(filepath.Join(f.volDir(), "upper", "edit"), []byte("x"), 0o644))
			}
			f.fail[c.fail] = errors.New("boom")
			wantKind(t, publish(p, f, testCommit), c.kind)
			var undo []string
			for _, s := range f.calls {
				if strings.HasPrefix(s, "lower.") && s != "lower.mount" {
					undo = append(undo, s)
				}
			}
			if !reflect.DeepEqual(undo, c.undo) {
				t.Fatalf("undo = %q, want %q", undo, c.undo)
			}
			if kept := exists(f.volDir()); kept != c.edits {
				t.Fatalf("volume kept = %v, want %v", kept, c.edits)
			}
		})
	}
}

func TestAFailedPublishNeverRemovesANodeLogThatAnotherProcessHolds(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	held := filepath.Join(f.volDir(), "lower.nodes")
	free := filepath.Join(f.volDir(), "layer0.nodes")
	must(t, os.MkdirAll(f.volDir(), 0o755))
	must(t, os.WriteFile(free, nil, 0o600))
	h, err := os.OpenFile(held, os.O_RDWR|os.O_CREATE, 0o600)
	must(t, err)
	t.Cleanup(func() { _ = h.Close() })
	must(t, syscall.Flock(int(h.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))
	f.fail["mountOverlay"] = errors.New("boom")
	if err := publish(p, f, testCommit); err == nil {
		t.Fatal("the publish worked")
	}
	if !exists(held) || exists(free) {
		t.Fatalf("held log kept %v, free log kept %v, want the held log kept and the free one removed", exists(held), exists(free))
	}
}

func TestARemovalOfALogNeverUnlinksTheLogThatReplacedItBetweenTheOpenAndTheLock(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "lower.nodes")
	must(t, os.WriteFile(path, nil, 0o600))
	var held *os.File
	removeUnheldLogAfterOpen(path, func() {
		must(t, os.Rename(path, path+".old"))
		var err error
		held, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
		must(t, err)
		must(t, syscall.Flock(int(held.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))
	})
	defer held.Close()
	if !exists(path) {
		t.Fatal("the log that replaced the probed one, and that another process holds, was unlinked")
	}
}

func TestOverlayPublishAfterRestartTakesTheStalePath(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	f.ents = []mountEntry{{Mountpoint: f.tgt, FSType: "overlay", Opts: map[string]string{"upperdir": filepath.Join(f.volDir(), "upper")}}}
	must(t, publish(p, f, testCommit))
	if got := withoutHost(f.calls)[:5]; !reflect.DeepEqual(got, []string{"mounts", "probe", "unmount T 0", "mounts", "openLower"}) {
		t.Fatalf("calls = %q", f.calls)
	}
}

func TestOverlayPublishStale(t *testing.T) {
	t.Parallel()
	upper := func(f *fakeMnt) string { return filepath.Join(f.volDir(), "upper") }
	seed := func(t *testing.T, f *fakeMnt) {
		must(t, os.MkdirAll(filepath.Join(upper(f), "d"), 0o755))
		must(t, os.MkdirAll(filepath.Join(f.volDir(), "work", "w"), 0o755))
		must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
	}
	t.Run("held by another namespace", func(t *testing.T) {
		p, f := newTransport(t)
		seed(t, f)
		f.ents = []mountEntry{{Mountpoint: "/workspace", FSType: "overlay", Opts: map[string]string{"upperdir": upper(f)}}}
		wantKind(t, publish(p, f, testCommit), transport.ErrUnavailable)
		wantCalls(t, f, "mounts", "probe")
		if !exists(filepath.Join(upper(f), "d")) {
			t.Fatal("the upper directory was touched")
		}
	})
	t.Run("a private copy keeps the lower untouched", func(t *testing.T) {
		p, f := newTransport(t)
		seed(t, f)
		o := map[string]string{"upperdir": upper(f)}
		f.ents = []mountEntry{{Mountpoint: f.tgt, FSType: "overlay", Opts: o}, {Mountpoint: "/workspace", FSType: "overlay", Opts: o}, {Mountpoint: filepath.Join(f.volDir(), "lower")}}
		wantKind(t, publish(p, f, testCommit), transport.ErrUnavailable)
		wantCalls(t, f, "mounts", "probe", "unmount T 0", "mounts")
	})
	t.Run("dead lower at the target is unmounted overlay first", func(t *testing.T) {
		p, f := newTransport(t)
		seed(t, f)
		f.ents = []mountEntry{
			{Mountpoint: f.tgt, FSType: "overlay", Opts: map[string]string{"upperdir": upper(f)}},
			{Mountpoint: filepath.Join(f.volDir(), "lower"), FSType: "fuse.motte-vfs"},
		}
		must(t, publish(p, f, testCommit))
		if got := f.calls[:5]; !reflect.DeepEqual(got, []string{"mounts", "probe", "unmount T 0", "mounts", "unmount S/vol/v1/lower 0"}) {
			t.Fatalf("calls = %q", f.calls)
		}
		if !exists(filepath.Join(upper(f), "d")) || exists(filepath.Join(f.volDir(), "work", "w")) {
			t.Fatal("upper must survive and work must be recreated")
		}
	})
	t.Run("busy target keeps everything", func(t *testing.T) {
		p, f := newTransport(t)
		seed(t, f)
		f.ents = []mountEntry{{Mountpoint: f.tgt, FSType: "overlay", Opts: map[string]string{"upperdir": upper(f)}}, {Mountpoint: filepath.Join(f.volDir(), "lower")}}
		f.fail["unmount T 0"] = syscall.EBUSY
		wantKind(t, publish(p, f, testCommit), transport.ErrUnavailable)
		wantCalls(t, f, "mounts", "probe", "unmount T 0")
		if !exists(filepath.Join(upper(f), "d")) || !exists(filepath.Join(f.volDir(), "work", "w")) {
			t.Fatal("a busy unmount touched upper or work")
		}
	})
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestOverlayBaseFileDecidesTheUpper(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, base string
		keep       bool
		legacy     bool
	}{
		{"same commit keeps upper", testCommit, true, false},
		{"other commit discards upper", otherSHA, false, false},
		{"missing base discards upper", "", false, false},
		{"legacy overlay directory is dropped", testCommit, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			p, f := newTransport(t)
			must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper"), 0o755))
			must(t, os.WriteFile(filepath.Join(f.volDir(), "upper", "edit"), []byte("x"), 0o644))
			if c.base != "" {
				must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(c.base), 0o600))
			}
			if c.legacy {
				must(t, os.MkdirAll(filepath.Join(f.volDir(), "overlay"), 0o755))
			}
			must(t, publish(p, f, testCommit))
			if got := exists(filepath.Join(f.volDir(), "upper", "edit")); got != c.keep {
				t.Fatalf("upper kept = %v, want %v", got, c.keep)
			}
			if b, _ := os.ReadFile(filepath.Join(f.volDir(), "base")); string(b) != testCommit || exists(filepath.Join(f.volDir(), "overlay")) {
				t.Fatalf("base = %q", b)
			}
		})
	}
}

func TestOverlayUnpublishOfUnknownVolume(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) (*Transport, *fakeMnt) {
		p, f := newTransport(t)
		must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper"), 0o755))
		must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
		f.ents = []mountEntry{{Mountpoint: f.tgt, FSType: "overlay", Opts: map[string]string{"upperdir": filepath.Join(f.volDir(), "upper")}}, {Mountpoint: filepath.Join(f.volDir(), "lower")}}
		return p, f
	}
	p, f := setup(t)
	must(t, unpublish(p, f))
	wantCalls(t, f, "unmount T 0", "mounts", "unmount S/vol/v1/lower 0")
	if exists(f.volDir()) {
		t.Fatal("the volume directory stayed")
	}
	p, f = setup(t)
	f.fail["unmount T 0"] = syscall.EBUSY
	wantKind(t, unpublish(p, f), transport.ErrUnavailable)
	wantCalls(t, f, "unmount T 0")
	if !exists(filepath.Join(f.volDir(), "upper")) {
		t.Fatal("upper was removed before the overlay unmounted")
	}
	p, f = setup(t)
	f.ents = append(f.ents, mountEntry{Mountpoint: "/workspace", FSType: "overlay", Opts: map[string]string{"upperdir": filepath.Join(f.volDir(), "upper")}})
	wantKind(t, unpublish(p, f), transport.ErrUnavailable)
	if !exists(filepath.Join(f.volDir(), "upper")) {
		t.Fatal("upper was removed while a namespace references it")
	}
}

func TestParseMountinfo(t *testing.T) {
	t.Parallel()
	text := `22 28 0:21 / /sys rw,nosuid,nodev,noexec,relatime shared:7 - sysfs sysfs rw
701 650 0:80 / /var/lib/kubelet/pods/u/volumes/kubernetes.io~csi/w/mount rw,relatime shared:1 master:2 - overlay overlay rw,lowerdir=/s/vol/a\040b/lower,upperdir=/s/vol/a\040b/upper,workdir=/s/vol/a\040b/work,redirect_dir=on,metacopy=on,index=off
702 650 0:81 / /s/vol/a\040b/lower ro,nosuid,nodev - fuse.motte-vfs motte-vfs ro,user_id=0,group_id=0,allow_other
`
	es, err := parseMountinfo(text)
	if err != nil || len(es) != 3 {
		t.Fatalf("entries = %d, err = %v", len(es), err)
	}
	if es[1].FSType != "overlay" || es[1].upperdir() != "/s/vol/a b/upper" || es[1].Opts["redirect_dir"] != "on" || es[1].Mountpoint != "/var/lib/kubelet/pods/u/volumes/kubernetes.io~csi/w/mount" {
		t.Fatalf("overlay entry = %+v", es[1])
	}
	if es[2].Mountpoint != "/s/vol/a b/lower" || es[2].FSType != "fuse.motte-vfs" || es[0].FSType != "sysfs" {
		t.Fatalf("entries = %+v", es)
	}
	if _, err := parseMountinfo("1 2 3:4 / /x rw"); err == nil {
		t.Fatal("a line without a separator parsed")
	}
}

// Catches a foreign mount, or a bind of a volume that is served, that counts as a lost volume, and a lost volume that does not count.
func TestPodMountsNamesTheVolumesOfTheStateDirectoryOnly(t *testing.T) {
	t.Parallel()
	proc := t.TempDir()
	must(t, os.Mkdir(filepath.Join(proc, "self"), 0o755))
	must(t, os.WriteFile(filepath.Join(proc, "self", "mountinfo"), []byte(`1 0 0:1 / /pods/a rw - overlay overlay rw,upperdir=/s/vol/a/upper
2 0 0:2 / /pods/b rw - overlay overlay rw,upperdir=/s2/vol/b/upper
3 0 0:3 / / rw - overlay overlay rw,upperdir=/var/lib/x/upper
4 0 0:4 / /pods/r rw - fuse.repos repos rw
5 0 0:5 / /s/vol/a/lower ro - fuse.motte-vfs motte-vfs ro
6 0 0:1 /sub /pods/u/volume-subpaths/a/c/0 rw - overlay overlay rw,upperdir=/s/vol/a/upper
7 0 0:4 / /pods/u/volume-subpaths/r/c/0 rw - fuse.repos repos rw
8 0 0:1 / /elsewhere rw - overlay overlay rw,upperdir=/s/vol/a/upper
9 0 0:9 / /pods/u/volume-subpaths/gone/c/0 rw - overlay overlay rw,upperdir=/s/vol/gone/upper
10 0 0:10 / /pods/u/volumes/kubernetes.io~csi/volume-subpaths/mount rw - overlay overlay rw,upperdir=/s/vol/n/upper
`), 0o600))
	got, err := PodMounts(proc, "/s", "fuse.repos")
	must(t, err)
	if want := [][]string{{"/pods/a", "/elsewhere"}, {"/pods/r"}, {"/pods/u/volumes/kubernetes.io~csi/volume-subpaths/mount"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("the volumes are %q, want %q", got, want)
	}
}

func TestOverlayUnpublishKeepsTheServedLowerWhileReferenced(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	must(t, publish(p, f, testCommit))
	f.calls = nil
	ref := mountEntry{Mountpoint: "/workspace", FSType: "overlay", Opts: map[string]string{"upperdir": filepath.Join(f.volDir(), "upper")}, PID: 77, NS: "mnt:[9]"}
	f.ents = append(f.ents, ref)
	err := unpublish(p, f)
	wantKind(t, err, transport.ErrUnavailable)
	if !strings.Contains(err.Error(), "pid 77") || !strings.Contains(err.Error(), "mnt:[9]") {
		t.Fatalf("the error does not name the holder: %v", err)
	}
	wantCalls(t, f, "unmount T 0", "mounts")
	if f.att == nil || !exists(f.volDir()) {
		t.Fatal("the entry or the volume went while a reference remained")
	}
	f.ents = f.ents[:len(f.ents)-1]
	must(t, unpublish(p, f))
	if f.att != nil || exists(f.volDir()) {
		t.Fatal("the retry left the volume")
	}
}

func TestCheckHostPID(t *testing.T) {
	t.Parallel()
	ns := func(m map[string]string) func(string) (string, error) {
		return func(p string) (string, error) { return m[p], nil }
	}
	host := map[string]string{"/proc/1/ns/pid": "pid:[1]", "/proc/self/ns/pid": "pid:[1]", "/proc/1/ns/mnt": "mnt:[1]", "/proc/self/ns/mnt": "mnt:[2]"}
	if err := CheckHostPID(ns(host)); err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]string{"/proc/self/ns/pid": "pid:[9]", "/proc/self/ns/mnt": "mnt:[1]", "/proc/1/ns/pid": ""} {
		m := maps.Clone(host)
		m[k] = v
		if err := CheckHostPID(ns(m)); err == nil || !strings.Contains(err.Error(), "hostPID") {
			t.Fatalf("%s=%q: err = %v", k, v, err)
		}
	}
}

func TestOverlayPublishFailureKeepsAVolumeThatAMountReferences(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	f.fail["mountOverlay"] = errors.New("boom")
	f.fail["lower.unmount"] = syscall.EBUSY
	wantKind(t, publish(p, f, testCommit), transport.ErrUnavailable)
	if !exists(f.volDir()) {
		t.Fatal("a volume with a mounted lower was removed")
	}
}

func TestOverlayUnpublishNeverWalksIntoTheLowerMountPoint(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper"), 0o755))
	must(t, os.MkdirAll(filepath.Join(f.volDir(), "lower"), 0o755))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "lower", "x"), []byte("x"), 0o644))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
	must(t, unpublish(p, f))
	if !exists(filepath.Join(f.volDir(), "lower", "x")) || exists(filepath.Join(f.volDir(), "upper")) {
		t.Fatal("unpublish must remove upper and leave the content of the lower mount point")
	}
}

func TestHostMountsFailsClosed(t *testing.T) {
	t.Parallel()
	const ovl = "5 1 0:9 / /w rw - overlay overlay rw,upperdir=/u\n6 1 0:9 / /v rw - fuse.x x rw\n"
	proc := t.TempDir()
	write := func(pid, ns, mountinfo string) {
		dir := filepath.Join(proc, pid)
		must(t, os.MkdirAll(filepath.Join(dir, "ns"), 0o755))
		must(t, os.Symlink(ns, filepath.Join(dir, "ns", "mnt")))
		if mountinfo != "" {
			must(t, os.WriteFile(filepath.Join(dir, "mountinfo"), []byte(mountinfo), 0o644))
		}
	}
	write("self", "mnt:[1]", "1 0 0:1 / / rw - ext4 /dev/x rw\n")
	write("10", "mnt:[2]", "")
	write("11", "mnt:[2]", ovl)
	es, err := hostMounts(proc)
	if err != nil || len(es) != 3 || es[1].upperdir() != "/u" || es[1].PID != 11 || es[1].NS != "mnt:[2]" {
		t.Fatalf("entries = %+v, err = %v", es, err)
	}
	must(t, os.WriteFile(filepath.Join(proc, "self", "mountinfo"), []byte("1 0 0:9 / /here rw - fuse.x x rw\n"), 0o644))
	scan := Holders(proc, "/here")
	must(t, os.WriteFile(filepath.Join(proc, "self", "mountinfo"), []byte("1 0 0:1 / / rw - ext4 /dev/x rw\n"), 0o644))
	if got, err := scan(); err != nil || !slices.Equal(got, []string{"/v (pid 11, mount namespace mnt:[2])"}) {
		t.Fatalf("holders = %q, %v", got, err)
	}
	if got, err := Holders(proc, "/none")(); err != nil || got != nil {
		t.Fatalf("holders of no mount = %q, %v", got, err)
	}
	must(t, os.Remove(filepath.Join(proc, "11", "mountinfo")))
	if es, err = hostMounts(proc); err != nil || len(es) != 1 {
		t.Fatalf("a namespace whose processes all exited is empty: %+v, %v", es, err)
	}
	must(t, os.WriteFile(filepath.Join(proc, "11", "mountinfo"), []byte("garbage"), 0o644))
	if _, err = hostMounts(proc); err == nil {
		t.Fatal("a mountinfo that does not parse must fail the scan")
	}
	write("12", "mnt:[3]", "7 1 0:9 / /kept rw - fuse.x x rw\n8 1 0:9 / /reused rw - tmpfs x rw\n")
	if got, err := scan(); err == nil || !slices.Equal(got, []string{"/kept (pid 12, mount namespace mnt:[3])"}) {
		t.Fatalf("a scan for holders beside a namespace that does not parse: %q, %v", got, err)
	}
	must(t, os.RemoveAll(filepath.Join(proc, "12")))
	must(t, os.Remove(filepath.Join(proc, "11", "mountinfo")))
	must(t, os.Mkdir(filepath.Join(proc, "11", "mountinfo"), 0o755))
	if _, err = hostMounts(proc); err == nil {
		t.Fatal("an unreadable mountinfo must fail the scan")
	}
}

func TestHostMountsSkipsAProcessThatIsExiting(t *testing.T) {
	t.Parallel()
	const ovl = "5 1 0:9 / /w rw - overlay overlay rw,upperdir=/u\n"
	proc := t.TempDir()
	write := func(pid, ns, mountinfo string) {
		dir := filepath.Join(proc, pid)
		must(t, os.MkdirAll(filepath.Join(dir, "ns"), 0o755))
		must(t, os.Symlink(ns, filepath.Join(dir, "ns", "mnt")))
		must(t, os.WriteFile(filepath.Join(dir, "mountinfo"), []byte(mountinfo), 0o644))
	}
	write("self", "mnt:[1]", "1 0 0:1 / / rw - ext4 /dev/x rw\n")
	write("10", "mnt:[2]", ovl)
	write("11", "mnt:[2]", ovl)
	exits := false
	invalid := func(name string) ([]byte, error) {
		if filepath.Base(filepath.Dir(name)) == "10" {
			if exits {
				_ = os.Remove(filepath.Join(proc, "10", "ns", "mnt"))
			}
			return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EINVAL}
		}
		return os.ReadFile(name)
	}
	if _, err := scanMounts(proc, procReader{invalid, os.Readlink}); err == nil {
		t.Fatal("EINVAL from a process whose namespace link remains must fail the scan")
	}
	exits = true
	es, err := scanMounts(proc, procReader{invalid, os.Readlink})
	if err != nil || len(es) != 2 || es[1].PID != 11 {
		t.Fatalf("a process that exits during the scan is replaced by the next one: %+v, %v", es, err)
	}
}

func TestHostMountsTakesADeniedLinkForGoneOnlyWhenTheProcessIsGone(t *testing.T) {
	t.Parallel()
	const ovl = "5 1 0:9 / /w rw - overlay overlay rw,upperdir=/u\n"
	proc := t.TempDir()
	for pid, ns := range map[string]string{"self": "mnt:[1]", "10": "mnt:[2]", "11": "mnt:[2]"} {
		must(t, os.MkdirAll(filepath.Join(proc, pid, "ns"), 0o755))
		must(t, os.Symlink(ns, filepath.Join(proc, pid, "ns", "mnt")))
		must(t, os.WriteFile(filepath.Join(proc, pid, "mountinfo"), []byte(ovl), 0o644))
	}
	ends := false
	denied := func(name string) (string, error) {
		if strings.HasPrefix(name, filepath.Join(proc, "10")) {
			if ends {
				_ = os.RemoveAll(filepath.Join(proc, "10"))
				ends = false
				return "", &os.PathError{Op: "readlink", Path: name, Err: syscall.EACCES}
			}
			if exists(filepath.Join(proc, "10")) {
				return "", &os.PathError{Op: "readlink", Path: name, Err: syscall.EACCES}
			}
		}
		return os.Readlink(name)
	}
	if _, err := scanMounts(proc, procReader{os.ReadFile, denied}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("a process that forbids the read and lives must fail the scan: %v", err)
	}
	ends = true
	es, err := scanMounts(proc, procReader{os.ReadFile, denied})
	if err != nil || len(es) != 2 || es[1].PID != 11 {
		t.Fatalf("a process that ended before the read of its link: %+v, %v", es, err)
	}
}

func TestHostStepsKeepTheOrderOfAPublishAndAnUnpublish(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	must(t, publish(p, f, testCommit))
	want := []string{"mounts", "probe", "host.prepare", "host.open", "openLower", "host.listen", "lower.mount", "host.serve"}
	if got := f.calls[:len(want)]; !reflect.DeepEqual(got, want) {
		t.Fatalf("publish:\n got %q\nwant %q", got, want)
	}
	f.calls = nil
	must(t, unpublish(p, f))
	wantAfter := []string{"unmount T 0", "mounts", "lower.unmount", "host.stop", "lower.close", "host.close"}
	if !reflect.DeepEqual(f.calls, wantAfter) {
		t.Fatalf("unpublish:\n got %q\nwant %q", f.calls, wantAfter)
	}
}

func TestAFailedSocketBindUndoesTheLowerAndRemovesAVolumeWithoutEdits(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	f.fail["host.listen"] = errors.New("bind")
	wantKind(t, publish(p, f, testCommit), nil)
	if slices.Contains(f.calls, "lower.mount") {
		t.Fatalf("the lower mounted after the bind failed: %q", f.calls)
	}
	for _, c := range []string{"lower.close", "host.stop", "host.close"} {
		if !slices.Contains(f.calls, c) {
			t.Fatalf("%q missing from the undo: %q", c, f.calls)
		}
	}
	if exists(f.volDir()) {
		t.Fatal("the rollback kept a volume without edits")
	}
}

func TestARefusedRepublishWritesNoHostFile(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	f.ents = []mountEntry{{Mountpoint: f.tgt, FSType: "overlay", Opts: map[string]string{"upperdir": filepath.Join(f.volDir(), "upper")}}}
	f.fail["unmount T 0"] = syscall.EBUSY
	wantKind(t, publish(p, f, testCommit), transport.ErrUnavailable)
	if slices.Contains(f.calls, "host.prepare") {
		t.Fatalf("the host recorded its files before the stale references were released: %q", f.calls)
	}
	if !slices.Contains(f.calls, "host.close") {
		t.Fatalf("a refused attach left the host open: %q", f.calls)
	}
}

type statWS struct {
	ctl.Workspace
	calls *tel.CallStats
}

func (w statWS) CallStats() *tel.CallStats { return w.calls }

func TestTheAttachmentForwardsTheCallStatsOfTheLower(t *testing.T) {
	t.Parallel()
	a := &attachment{Workspace: statWS{calls: &tel.CallStats{}}}
	if a.CallStats() == nil {
		t.Fatal("the control server finds no call stats on the attachment")
	}
	if (&attachment{}).CallStats() != nil {
		t.Fatal("an attachment over a workspace without call stats answers some")
	}
}

func TestARefusedGrantIsDenied(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	f.fail["openLower"] = store.ErrGrantRefused
	wantKind(t, publish(p, f, testCommit), transport.ErrDenied)
}

func TestAFailedCacheOpenReleasesTheStaleMountsAndKeepsRetainedEdits(t *testing.T) {
	t.Parallel()
	for _, edits := range []bool{false, true} {
		p, f := newTransport(t)
		upper := filepath.Join(f.volDir(), "upper")
		f.ents = []mountEntry{{Mountpoint: f.tgt, FSType: "overlay", Opts: map[string]string{"upperdir": upper}}}
		if edits {
			must(t, os.MkdirAll(upper, 0o755))
			must(t, os.WriteFile(filepath.Join(upper, "edit"), []byte("x"), 0o644))
		}
		f.fail["host.open"] = errors.New("damaged cache")
		var kind error
		if edits {
			kind = transport.ErrUnavailable
		}
		wantKind(t, publish(p, f, testCommit), kind)
		if !slices.Contains(f.calls, "unmount T 0") || slices.Contains(f.calls, "openLower") {
			t.Fatalf("edits=%v: the stale overlay was not released before the failure: %q", edits, f.calls)
		}
		if exists(f.volDir()) != edits {
			t.Fatalf("edits=%v: volume kept = %v", edits, exists(f.volDir()))
		}
	}
}

func TestValidateRefusesACharacterOverlayfsOptionsCannotCarry(t *testing.T) {
	t.Parallel()
	p, f := newTransport(t)
	w := f.workspace(testCommit)
	must(t, p.Validate(w))
	for _, bad := range []string{"a,b", "a:b", `a\b`} {
		w.StateDir = filepath.Join(f.state, bad)
		wantKind(t, p.Validate(w), transport.ErrInvalid)
	}
}
