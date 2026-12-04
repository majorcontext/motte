//go:build linux

package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/majorcontext/motte/internal/layerrow"
	"github.com/majorcontext/motte/internal/vfs/layers"
	volattr "github.com/majorcontext/motte/volume"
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
	key, err := layers.KeyOf(func(string) ([]byte, error) { return []byte(lock), nil }, d)
	must(t, err)
	return key
}

func layerPlugin(t *testing.T, lock string) (*NodePlugin, *fakeMnt) {
	p, f := newOverlayPlugin(t)
	f.files = map[string][]byte{"pnpm-lock.yaml": []byte(lock), layers.FilePath: []byte(layerFile)}
	f.rows = map[string]layerrow.Row{keyOf(t, "lock v1"): {Tree: layerTree}}
	f.rows[keyFor(t, layerDecl2, "lock v1")] = layerrow.Row{Tree: layerTree2}
	return p, f
}

func publishLayers(p *NodePlugin, f *fakeMnt) error {
	attrs := volattr.Publication{Workspace: "b", Epoch: 1, Repo: "gh:o/r", Commit: testCommit, LayerEnv: &volattr.LayerEnv{Platform: "linux/amd64/glibc", Mount: "/work/app"}}.Attributes()
	attrs[volattr.PodUIDAttr], attrs[volattr.PodNamespaceAttr] = "abc-123", "ws"
	_, err := p.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{VolumeId: "v1", TargetPath: f.tgt, VolumeContext: attrs})
	return err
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
	must(t, publishLayers(p, f))
	got := overlayOpts(f)
	if !strings.HasPrefix(got, "lowerdir=S/vol/v1/lower:S/vol/v1/layer0:S/vol/v1/layer1,upperdir=") || !strings.Contains(got, ",redirect_dir=off,metacopy=off,") {
		t.Fatalf("overlay options = %q, want the base before the layers, with no redirect and no metacopy", got)
	}
	if len(f.opened) != 2 || f.opened[0] != layerTree || f.opened[1] != layerTree2 {
		t.Errorf("opened trees = %v", f.opened)
	}
	if b, _ := os.ReadFile(filepath.Join(f.volDir(), "layers")); string(b) != keyOf(t, "lock v1")+"\n"+keyFor(t, layerDecl2, "lock v1") {
		t.Errorf("layer record = %q", b)
	}
	f.calls = nil
	must(t, unpublish(p, f))
	var order []string
	for _, c := range f.calls {
		if strings.Contains(c, "unmount") || strings.Contains(c, "close") {
			order = append(order, c)
		}
	}
	want := []string{"unmount T 0", "layer.unmount", "layer.close", "layer.unmount", "layer.close", "lower.unmount", "lower.close"}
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
	wantCode(t, publishLayers(p, f), codes.Unavailable)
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
		if err := publishLayers(p, f); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "damaged") {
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
	wantCode(t, publishLayers(p, f), codes.Internal)
	var order []string
	for _, c := range f.calls {
		if strings.Contains(c, "unmount") {
			order = append(order, c)
		}
	}
	if got := strings.Join(order, ","); got != "layer.unmount,layer.unmount,lower.unmount" {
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
	attrs := volattr.Publication{Workspace: "b", Epoch: 1, Repo: "gh:o/r", Commit: testCommit}.Attributes()
	attrs[volattr.PodUIDAttr], attrs[volattr.PodNamespaceAttr] = "abc-123", "ws"
	_, err := p.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{VolumeId: "v1", TargetPath: f.tgt, VolumeContext: attrs})
	must(t, err)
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
