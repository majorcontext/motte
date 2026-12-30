//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/layers"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
)

const (
	layerTree  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	layerTree2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

var layerDecl = layers.Declaration{Platform: "linux/amd64/glibc", Mount: "/work/app", Roots: []string{"node_modules"}, Files: []string{"pnpm-lock.yaml"}}

var layerDecl2 = layers.Declaration{Platform: "linux/amd64/glibc", Mount: "/work/app", Roots: []string{"tools"}, Files: []string{"pnpm-lock.yaml"}}

const layerFile = `{"version":1,"layers":[{"roots":["node_modules"],"files":["pnpm-lock.yaml"]},{"roots":["tools"],"files":["pnpm-lock.yaml"]}]}`

func keyOf(t *testing.T, lock string) string { return keyFor(t, layerDecl, lock) }

func keyFor(t *testing.T, d layers.Declaration, lock string) string {
	t.Helper()
	key, err := layers.KeyOf(func(string) (gitpack.SHA, error) { return gitpack.Hash(gitpack.Blob, []byte(lock)), nil }, d)
	must(t, err)
	return key
}

func layerPlugin(t *testing.T, lock string) (*Transport, *fakeMnt) {
	p, f := newTransport(t)
	f.files = map[string][]byte{"pnpm-lock.yaml": []byte(lock), layers.FilePath: []byte(layerFile)}
	f.rows = map[string]layerrow.Row{keyOf(t, "lock v1"): {Tree: layerTree}}
	f.rows[keyFor(t, layerDecl2, "lock v1")] = layerrow.Row{Tree: layerTree2}
	return p, f
}

func publishLayers(p *Transport, f *fakeMnt) error {
	f.layerEnv = &volattr.LayerEnv{Platform: "linux/amd64/glibc", Mount: "/work/app"}
	return publish(p, f, testCommit)
}

func overlayOpts(f *fakeMnt) string {
	for _, c := range f.calls {
		if rest, ok := strings.CutPrefix(c, "mountOverlay T "); ok {
			return rest
		}
	}
	return ""
}

func TestLayerSitsBelowTheBaseAndMountsOnlyForItsKey(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	var keys []string
	f.onOpen = func(cfg lower.Config) { keys = append(keys, cfg.LayerKey) }
	must(t, publishLayers(p, f))
	if want := []string{"", keyOf(t, "lock v1"), keyFor(t, layerDecl2, "lock v1")}; !slices.Equal(keys, want) {
		t.Errorf("the lowers opened with the layer keys %q, want %q", keys, want)
	}
	got := overlayOpts(f)
	if !strings.HasPrefix(got, "lowerdir=S/vol/v1/lower:S/vol/v1/layer0:S/vol/v1/layer1,upperdir=") || !strings.Contains(got, ",redirect_dir=off,metacopy=off,") {
		t.Fatalf("overlay options = %q, want the base before the layers, with no redirect and no metacopy", got)
	}
	if len(f.opened) != 2 || f.opened[0] != layerTree || f.opened[1] != layerTree2 {
		t.Errorf("opened trees = %v", f.opened)
	}
	if b, _ := os.ReadFile(filepath.Join(f.volDir(), "layers")); string(b) != keyOf(t, "lock v1")+" tree "+layerTree+"\n"+keyFor(t, layerDecl2, "lock v1")+" tree "+layerTree2 {
		t.Errorf("layer record = %q", b)
	}
	f.calls = nil
	must(t, unpublish(p, f))
	var order []string
	for _, c := range withoutHost(f.calls) {
		if strings.Contains(c, "unmount") || strings.Contains(c, "close") {
			order = append(order, c)
		}
	}
	want := []string{"unmount T 0", "unmount S/vol/v1/layer1 0", "layer.unmount", "layer.close", "unmount S/vol/v1/layer0 0", "layer.unmount", "layer.close", "lower.unmount", "lower.close"}
	if strings.Join(order, ",") != strings.Join(want, ",") {
		t.Errorf("release order = %q, want %q", order, want)
	}

	for name, lock := range map[string]string{"another lockfile": "lock v2", "no lockfile": ""} {
		p, f := layerPlugin(t, lock)
		if lock == "" {
			delete(f.files, "pnpm-lock.yaml")
		}
		must(t, publishLayers(p, f))
		if got := overlayOpts(f); !strings.HasPrefix(got, "lowerdir=S/vol/v1/lower,upperdir=") || len(f.opened) != 0 {
			t.Errorf("%s: options %q, opened %v, want no layer", name, got, f.opened)
		}
	}
}

func TestVolumeWithEditsMountsItsRecordedLayersOrFails(t *testing.T) {
	t.Parallel()
	seed := func(f *fakeMnt, recorded string) {
		must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper"), 0o755))
		must(t, os.WriteFile(filepath.Join(f.volDir(), "upper", "edit"), []byte("x"), 0o644))
		must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
		must(t, os.WriteFile(filepath.Join(f.volDir(), "layers"), []byte(recorded), 0o600))
	}
	p, f := layerPlugin(t, "lock v2")
	seed(f, keyOf(t, "lock v1"))
	must(t, publishLayers(p, f))
	if got := overlayOpts(f); !strings.HasPrefix(got, "lowerdir=S/vol/v1/lower:S/vol/v1/layer0,") || strings.Contains(got, "layer1") {
		t.Errorf("options = %q, want the recorded layer although the inputs now give another key", got)
	}

	p, f = layerPlugin(t, "lock v1")
	seed(f, keyOf(t, "lock v1"))
	f.rows = nil
	wantKind(t, publishLayers(p, f), transport.ErrUnavailable)
	if overlayOpts(f) != "" || !exists(filepath.Join(f.volDir(), "upper", "edit")) {
		t.Error("a volume with edits mounted without its layer, or lost its edits")
	}

	p, f = layerPlugin(t, "lock v1")
	seed(f, "")
	must(t, publishLayers(p, f))
	if got := overlayOpts(f); !strings.HasPrefix(got, "lowerdir=S/vol/v1/lower,") || len(f.opened) != 0 {
		t.Errorf("options = %q: a layer that did not exist when upper was written must not appear under it", got)
	}
}

func TestADamagedRecordFailsAVolumeWithEdits(t *testing.T) {
	t.Parallel()
	for name, record := range map[string]func(string) error{
		"not a key":    func(file string) error { return os.WriteFile(file, []byte("zzz"), 0o600) },
		"unreadable":   func(file string) error { return os.Mkdir(file, 0o700) },
		"short record": func(file string) error { return os.WriteFile(file, []byte(keyOf(t, "lock v1")[:63]), 0o600) },
	} {
		p, f := layerPlugin(t, "lock v1")
		must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper"), 0o755))
		must(t, os.WriteFile(filepath.Join(f.volDir(), "upper", "edit"), []byte("x"), 0o644))
		must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
		must(t, record(filepath.Join(f.volDir(), "layers")))
		if err := publishLayers(p, f); !errors.Is(err, transport.ErrUnavailable) || !strings.Contains(err.Error(), "damaged") {
			t.Errorf("%s: publish = %v, want Unavailable for a damaged record", name, err)
		}
		if overlayOpts(f) != "" || !exists(filepath.Join(f.volDir(), "upper", "edit")) {
			t.Errorf("%s: the volume mounted with a damaged record, or lost its edits", name)
		}
	}
}

func TestAFailedOverlayMountReleasesTheLayersFromTheLast(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	f.fail["mountOverlay"] = errors.New("boom")
	wantKind(t, publishLayers(p, f), nil)
	var order []string
	for _, c := range f.calls {
		if strings.Contains(c, "unmount") {
			order = append(order, c)
		}
	}
	if got := strings.Join(order, ","); got != "unmount S/vol/v1/layer1 0,layer.unmount,unmount S/vol/v1/layer0 0,layer.unmount,lower.unmount" {
		t.Errorf("rollback order = %q", got)
	}
}

func TestUnpublishAfterARestartUnmountsTheStaleLayers(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	must(t, os.MkdirAll(f.volDir(), 0o755))
	for _, d := range []string{"layer0", "layer1"} {
		must(t, os.Mkdir(filepath.Join(f.volDir(), d), 0o755))
	}
	must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
	f.ents = []mountEntry{
		{Mountpoint: f.tgt, FSType: "overlay", Opts: map[string]string{"upperdir": filepath.Join(f.volDir(), "upper")}},
		{Mountpoint: filepath.Join(f.volDir(), "lower"), FSType: "fuse.motte-vfs"},
		{Mountpoint: filepath.Join(f.volDir(), "layer0"), FSType: "fuse.motte-vfs"},
		{Mountpoint: filepath.Join(f.volDir(), "layer1"), FSType: "fuse.motte-vfs"},
	}
	must(t, unpublish(p, f))
	var got []string
	for _, c := range f.calls {
		if strings.HasPrefix(c, "unmount ") {
			got = append(got, strings.Fields(c)[1])
		}
	}
	want := []string{"T", "S/vol/v1/layer1", "S/vol/v1/layer0", "S/vol/v1/lower"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("unmounts = %q, want %q", got, want)
	}
	if exists(f.volDir()) {
		t.Error("the volume directory stays")
	}
}

func TestNoLayerWithoutAGoodFileOrTheEnvironment(t *testing.T) {
	t.Parallel()
	for name, edit := range map[string]func(*fakeMnt){
		"a bad file": func(f *fakeMnt) { f.files[layers.FilePath] = []byte("{") },
		"no file":    func(f *fakeMnt) { delete(f.files, layers.FilePath) },
		"a tool that the environment lacks": func(f *fakeMnt) {
			f.files[layers.FilePath] = []byte(`{"version":1,"layers":[{"roots":["node_modules"],"files":["pnpm-lock.yaml"],"tools":["node"]}]}`)
		},
	} {
		p, f := layerPlugin(t, "lock v1")
		edit(f)
		must(t, publishLayers(p, f))
		if got := overlayOpts(f); !strings.HasPrefix(got, "lowerdir=S/vol/v1/lower,upperdir=") || len(f.opened) != 0 {
			t.Errorf("%s: options %q, opened %v, want no layer", name, got, f.opened)
		}
	}
	p, f := layerPlugin(t, "lock v1")
	must(t, publish(p, f, testCommit))
	if len(f.opened) != 0 {
		t.Errorf("a publication without the environment mounted %v", f.opened)
	}
}

func TestTheControlSocketPacksTheDeclaredLayersAndTheyEndAtUnpublish(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	must(t, publishLayers(p, f))
	if f.packs == nil {
		t.Fatal("the control socket has no layer service")
	}
	for index, want := range map[int]bool{1: false, 2: true} {
		_, err := f.packs.PackDeclared(t.Context(), &index)
		if errors.Is(err, layers.ErrIndex) != want {
			t.Errorf("index %d: %v, want ErrIndex = %v: the file declares two layers", index, err, want)
		}
	}
	must(t, unpublish(p, f))
	if _, err := f.packs.PackDeclared(t.Context(), nil); !errors.Is(err, layers.ErrClosed) {
		t.Errorf("a pack after the unpublish: %v, want ErrClosed", err)
	}
}

func TestAFailedLayerUnmountStaysUntilARetrySucceeds(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	must(t, publishLayers(p, f))
	f.fail["unmount S/vol/v1/layer1 0"] = errors.New("busy")
	f.fail["unmount S/vol/v1/layer1 2"] = errors.New("busy")
	if err := f.att.Detach(t.Context()); err == nil {
		t.Fatal("a failed layer unmount answered nil")
	}
	clear(f.fail)
	f.calls = nil
	must(t, f.att.Detach(t.Context()))
	if got := withoutHost(f.calls); !slices.Equal(got, []string{"unmount T 0", "mounts", "unmount S/vol/v1/layer1 0", "layer.unmount", "layer.close", "lower.unmount", "lower.close"}) {
		t.Fatalf("the retry forgot the failed layer: %q", got)
	}
}

func attachSecond(t *testing.T, p *Transport, f *fakeMnt) transport.Attachment {
	t.Helper()
	w := f.workspace(testCommit)
	w.StateDir, w.Target = filepath.Join(f.state, "vol", "v2"), filepath.Join(f.state, "target2")
	att, err := p.Attach(t.Context(), w)
	must(t, err)
	return att
}

func TestVolumesOfOneNodeShareTheMountOfALayer(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	must(t, publishLayers(p, f))
	first := f.att
	second := attachSecond(t, p, f)
	if len(f.opened) != 2 {
		t.Fatalf("opened %v, want one mount for each of the two layers", f.opened)
	}
	binds := 0
	for _, c := range f.calls {
		if strings.HasPrefix(c, "bind S/shared/") {
			binds++
		}
	}
	if binds != 4 {
		t.Errorf("%d binds, want 4 for two volumes of two layers", binds)
	}
	f.calls = nil
	must(t, first.Detach(t.Context()))
	for _, c := range f.calls {
		if strings.HasPrefix(c, "layer.") {
			t.Fatalf("the first detach touched a shared mount that the second volume holds: %q", f.calls)
		}
	}
	must(t, second.Detach(t.Context()))
	if n := strings.Count(strings.Join(f.calls, ","), "layer.close"); n != 2 {
		t.Errorf("%d layer closes after the last detach, want 2: %q", n, f.calls)
	}
}

func TestAVolumeWithEditsMountsTheRecordedTreeWithoutItsRow(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper"), 0o755))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "upper", "edit"), []byte("x"), 0o644))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "layers"), []byte(keyOf(t, "lock v1")+" tree "+layerTree2), 0o600))
	f.rows = nil
	must(t, publishLayers(p, f))
	if len(f.opened) != 1 || f.opened[0] != layerTree2 {
		t.Errorf("opened %v, want the tree of the record", f.opened)
	}
}

func TestReleaseOfADeadVolumeReclaimsTheSharedMountsOfADeadProcess(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	must(t, os.MkdirAll(filepath.Join(f.volDir(), "layer0"), 0o755))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
	shared := filepath.Join(f.state, "shared", layerTree+"-7000000000")
	f.ents = []mountEntry{
		{Mountpoint: filepath.Join(f.volDir(), "lower"), FSType: "fuse.motte-vfs"},
		{Mountpoint: filepath.Join(f.volDir(), "layer0"), FSType: "fuse.motte-vfs"},
		{Mountpoint: shared, FSType: "fuse.motte-vfs"},
	}
	must(t, os.MkdirAll(filepath.Dir(shared), 0o755))
	logs := []string{shared + ".nodes", filepath.Join(f.volDir(), "lower.nodes"), filepath.Join(f.volDir(), "layer0.nodes")}
	for _, l := range logs {
		must(t, os.WriteFile(l, []byte("log"), 0o600))
	}
	must(t, unpublish(p, f))
	if strings.Count(strings.Join(f.calls, ","), "unmount S/shared/") != 1 {
		t.Errorf("calls %q, want one unmount of the dead shared mount", f.calls)
	}
	for _, l := range logs {
		if _, err := os.Lstat(l); err == nil {
			t.Errorf("the node log %s of a dead mount stays", l)
		}
	}
}

func TestAFailedOpenOfASharedMountLeavesNothingAndTheNextVolumeRetries(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	f.fail["layer.mount"] = errors.New("boom")
	must(t, publishLayers(p, f))
	if got := overlayOpts(f); strings.Contains(got, "layer0") || len(p.shared.m) != 0 {
		t.Fatalf("options %q, %d shared entries: a failed open must leave no layer and no entry", got, len(p.shared.m))
	}
	clear(f.fail)
	f.calls = nil
	must(t, unpublish(p, f))
	must(t, publishLayers(p, f))
	if got := overlayOpts(f); !strings.Contains(got, "layer1") {
		t.Errorf("options = %q, want both layers after the retry", got)
	}
}

func TestVolumesOfAnotherOwnerShareNoLayerMount(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	o, err := pathsOf(f.volDir())
	must(t, err)
	tree, _ := gitpack.ParseSHA(layerTree)
	for _, uid := range []uint32{1, 1, 2} {
		e := layerEnv{cfg: lower.Config{UID: uid}, base: fakeLower{f, "lower.", nil}, o: o, by: cleanupLimit()}
		if _, err := p.shared.acquire(t.Context(), f, e, tree); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.opened) != 2 {
		t.Errorf("opened %v, want one mount for each owner", f.opened)
	}
}

func TestReleaseOfADeadVolumeSparesTheSharedMountsOfLiveVolumes(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	must(t, publishLayers(p, f))
	dead := filepath.Join(f.state, "vol", "v2")
	must(t, os.MkdirAll(dead, 0o755))
	must(t, os.WriteFile(filepath.Join(dead, "base"), []byte(testCommit), 0o600))
	w := f.workspace(testCommit)
	w.StateDir = dead
	f.calls = nil
	if _, err := p.Release(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(f.calls, ","), "unmount S/shared/") {
		t.Errorf("calls %q: a live shared mount was unmounted", f.calls)
	}
}

func TestAVolumeWhoseGrantDoesNotCoverALayerNeitherWaitsForItsRunningOpenNorGetsIt(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	opening, gate, first := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	f.onOpen = func(cfg lower.Config) {
		if cfg.Tree.String() == layerTree {
			close(opening)
			<-gate
		}
	}
	f.layerEnv = &volattr.LayerEnv{Platform: "linux/amd64/glibc", Mount: "/work/app"}
	w := f.workspace(testCommit)
	go func() { _, err := p.Attach(t.Context(), w); first <- err }()
	<-opening
	f.lookup = func(context.Context, string) error { return store.ErrGrantRefused }
	second := attachSecond(t, p, f)
	if len(f.opened) != 0 || slices.ContainsFunc(f.calls, func(c string) bool { return strings.HasPrefix(c, "bind S/shared/") }) {
		t.Errorf("opened %v, calls %q: a refused volume must get no layer", f.opened, f.calls)
	}
	must(t, second.Detach(t.Context()))
	close(gate)
	must(t, <-first)
	if len(f.opened) != 2 {
		t.Errorf("opened %v, want the two layers of the volume with the grant", f.opened)
	}
}

func TestAWaiterThatIsCancelledDropsItsReferenceOnly(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	o, err := pathsOf(f.volDir())
	must(t, err)
	tree, _ := gitpack.ParseSHA(layerTree)
	e := layerEnv{cfg: lower.Config{}, base: fakeLower{f, "lower.", nil}, o: o, by: cleanupLimit()}
	k := sharedKey{tree: layerTree, time: e.base.time().UnixNano()}
	sh := &shared{key: k, dir: filepath.Join(f.state, "shared", "x"), refs: &refStore{}, n: 1, ready: make(chan struct{})}
	p.shared.m = map[sharedKey]*shared{k: sh}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.shared.acquire(ctx, f, e, tree); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquire = %v, want the cancellation", err)
	}
	if sh.n != 1 || p.shared.m[k] != sh {
		t.Errorf("n = %d, entry kept = %v: the waiter must drop only its own reference", sh.n, p.shared.m[k] == sh)
	}
}
