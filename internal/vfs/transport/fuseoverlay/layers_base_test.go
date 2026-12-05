//go:build linux

package fuseoverlay

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/layers"
)

func withBase(t *testing.T, f *fakeMnt, d layers.Declaration, lock string) (key, base string) {
	t.Helper()
	base, err := layers.BaseKeyOf(d)
	must(t, err)
	key = keyFor(t, d, lock)
	row := f.rows[key]
	row.Base = base
	f.rows[key] = row
	return key, base
}

func mountOf(f *fakeMnt, key string) layers.Mount {
	return f.packs.(*layers.Service).MountOf(key)
}

func TestAMissMountsTheNearestLayerOfTheBaseAsAStartingPointAndNeverAsAHit(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v2")
	old, _ := withBase(t, f, layerDecl, "lock v1")
	must(t, publishLayers(p, f))
	if len(f.opened) != 1 || f.opened[0] != layerTree {
		t.Fatalf("opened %v, want the tree of the base layer", f.opened)
	}
	fresh := keyOf(t, "lock v2")
	if b, _ := os.ReadFile(filepath.Join(f.volDir(), "layers")); string(b) != "base "+old+" "+fresh {
		t.Errorf("record = %q", b)
	}
	if m := mountOf(f, fresh); m.Hit || m.Base != old {
		t.Errorf("mount of the missed key = %+v, want hit=false base=%s", m, old)
	}
}

func TestAHitReportsNoBaseAndTheHitPathIsUnchanged(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v1")
	withBase(t, f, layerDecl, "lock v1")
	must(t, publishLayers(p, f))
	if m := mountOf(f, keyOf(t, "lock v1")); !m.Hit || m.Base != "" {
		t.Errorf("mount of a hit = %+v", m)
	}
	if len(f.opened) != 2 {
		t.Errorf("opened %v, want the two layers of their own keys", f.opened)
	}
}

func TestAFailedBaseLookupMountsNoLayer(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v2")
	withBase(t, f, layerDecl, "lock v1")
	f.baseErr = errors.New("store down")
	must(t, publishLayers(p, f))
	if len(f.opened) != 0 || mountOf(f, keyOf(t, "lock v2")).Base != "" {
		t.Errorf("opened %v after a failed lookup", f.opened)
	}
}

func TestAVolumeWithEditsRemountsItsRecordedBaseLayer(t *testing.T) {
	t.Parallel()
	p, f := layerPlugin(t, "lock v3")
	old, _ := withBase(t, f, layerDecl, "lock v1")
	declared := keyOf(t, "lock v2")
	must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper"), 0o755))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "upper", "edit"), []byte("x"), 0o644))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
	must(t, os.WriteFile(filepath.Join(f.volDir(), "layers"), []byte("base "+old+" "+declared), 0o600))
	must(t, publishLayers(p, f))
	if len(f.opened) != 1 || f.opened[0] != layerTree || !strings.Contains(overlayOpts(f), "layer0") {
		t.Errorf("opened %v, options %q", f.opened, overlayOpts(f))
	}
	if m := mountOf(f, declared); m.Hit || m.Base != old {
		t.Errorf("mount = %+v, want the recorded base", m)
	}
}
