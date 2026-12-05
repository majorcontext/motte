//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/layerpack"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/layers"
	"github.com/majorcontext/motte/internal/vfs/lower"
	"github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/transport"
	volattr "github.com/majorcontext/motte/volume"
)

type layerMount struct {
	lower   lowerLayer
	dir     string
	mounted bool
	closed  bool
}

func (lm *layerMount) release(m mounter) error {
	if lm.closed {
		return nil
	}
	if lm.mounted {
		if err := lm.lower.unmount(); err != nil {
			if derr := m.unmount(lm.dir, syscall.MNT_DETACH); derr != nil {
				return err
			}
		}
		lm.mounted = false
	}
	lm.lower.close()
	lm.closed = true
	return nil
}

type layerEnv struct {
	cfg   lower.Config
	base  lowerLayer
	env   *volattr.LayerEnv
	o     overlayPaths
	edits bool
	tel   tel.Telemetry
	packs func(ctl.LayerPacker)
}

// mountLayers mounts the layers under the overlay. A volume with edits in upper mounts exactly the layers that its
// record names, because a copied-up file or a directory that upper created can depend on them.
func mountLayers(ctx context.Context, m mounter, e layerEnv) ([]*layerMount, error) {
	recorded, err := readKeys(e.o.layers)
	if err != nil {
		return nil, fmt.Errorf("the layer record of the volume is damaged: %w", err)
	}
	keys := recorded
	if !e.edits {
		keys = declaredKeys(ctx, e)
	}
	var out []*layerMount
	var mounted []string
	fail := func(err error) ([]*layerMount, error) {
		for _, lm := range slices.Backward(out) {
			if rerr := lm.release(m); rerr != nil {
				e.tel.LogError(ctx, "undo of a layer mount", rerr)
			}
		}
		return nil, err
	}
	for _, key := range keys {
		lm, err := mountLayer(ctx, m, e, len(out), key)
		if err != nil {
			if e.edits {
				return fail(transport.Wrap(transport.ErrUnavailable, "layer %s of the volume does not mount: %v", key, err))
			}
			e.tel.LogError(ctx, "a layer does not mount", err)
			continue
		}
		out, mounted = append(out, lm), append(mounted, key)
	}
	if err := writeKeys(e.o, mounted); err != nil {
		return fail(err)
	}
	return out, nil
}

// layerDecls reads the layer file of the commit and joins it with the environment of the volume.
func layerDecls(ctx context.Context, e layerEnv) []layers.Declaration {
	if e.env == nil {
		return nil
	}
	decls, err := layers.Resolve(func(name string) ([]byte, error) { return e.base.readFile(ctx, name) }, *e.env)
	if err != nil {
		e.tel.LogError(ctx, "the layer file gives no layer or not all", err)
	}
	return decls
}

func declaredKeys(ctx context.Context, e layerEnv) []string {
	read := func(name string) ([]byte, error) { return e.base.readFile(ctx, name) }
	var keys []string
	for _, d := range layerDecls(ctx, e) {
		key, err := layers.KeyOf(read, d)
		if err != nil {
			e.tel.LogError(ctx, "a layer declaration gives no key", err)
			continue
		}
		if !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}
	return keys
}

// startPacks hands the host the service that packs the declared layers of the merged view at
// target. It ends before the overlay unmounts, because a pack that reads the view keeps the mount busy.
func startPacks(e layerEnv, target string, y *layer) {
	st, ok := e.cfg.Store.(layers.Store)
	if !ok || e.packs == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	svc := layers.New(ctx, os.DirFS(target), st, layerpack.Limits{Files: 1 << 20, Bytes: 8 << 30}, layerDecls(ctx, e))
	svc.Tel = e.tel
	e.packs(svc)
	y.stopPacks = func() { cancel(); svc.Close() }
}

func mountLayer(ctx context.Context, m mounter, e layerEnv, i int, key string) (*layerMount, error) {
	row, err := m.layerRow(ctx, e.cfg, key)
	if err != nil {
		return nil, err
	}
	tree, err := gitpack.ParseSHA(row.Tree)
	if err != nil {
		return nil, err
	}
	cfg := e.cfg
	cfg.Tree, cfg.TreeTime, cfg.Prefetch = tree, e.base.time(), true
	lower, err := m.openLower(ctx, cfg)
	if err != nil {
		return nil, err
	}
	lm := &layerMount{lower: lower, dir: e.o.layerDir(i)}
	if err := os.Mkdir(lm.dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		lower.close()
		return nil, err
	}
	if err := lower.mount(ctx, lm.dir); err != nil {
		lower.close()
		return nil, err
	}
	lm.mounted = true
	return lm, nil
}

var layerKeyHex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// readKeys reads the record: one key on each line. A volume with no record has no layers. Any other failure, and a
// line that is no key, fail, so a damaged record never mounts an edited upper directory with other layers.
func readKeys(file string) ([]string, error) {
	raw, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	keys := strings.Fields(string(raw))
	for _, k := range keys {
		if !layerKeyHex.MatchString(k) {
			return nil, fmt.Errorf("the record holds %q, which is no layer key", k)
		}
	}
	return keys, nil
}

func writeKeys(o overlayPaths, keys []string) error {
	if err := writeDurable(o.vol, o.layers, strings.Join(keys, "\n")); err != nil {
		return fmt.Errorf("record the layers: %w", err)
	}
	return nil
}
