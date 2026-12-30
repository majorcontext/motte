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
	"sync"
	"syscall"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerpack"
	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/layers"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
)

type layerMount struct {
	ref     *sharedRef
	dir     string
	tree    string
	mounted bool
	closed  bool
	// declared is the key that the layer stands for. base is the key of the tree that the mount serves when that tree
	// is a starting point for declared and no layer of it, and is empty for a layer of declared itself.
	declared string
	base     string
}

func (lm *layerMount) release(m mounter, s *sharedMounts, tl tel.Telemetry, by time.Time) error {
	if lm.closed {
		return nil
	}
	if lm.mounted {
		if err := umount(m, lm.dir); err != nil {
			if derr := m.unmount(lm.dir, syscall.MNT_DETACH); derr != nil {
				return err
			}
		}
		lm.mounted = false
	}
	if err := s.release(tl, lm.ref, by); err != nil {
		return err
	}
	lm.closed = true
	return nil
}

// abandon is release for a publish that failed. A bind that stays holds its file system, not the entry of the shared layer.
func (lm *layerMount) abandon(m mounter, s *sharedMounts, tl tel.Telemetry, by time.Time) {
	err := lm.release(m, s, tl, by)
	if err != nil && lm.mounted {
		lm.mounted = false
		err = errors.Join(err, lm.release(m, s, tl, by))
	}
	if err != nil {
		tl.LogError(context.Background(), "undo of a layer mount", err)
	}
}

type layerEnv struct {
	cfg   lower.Config
	base  lowerLayer
	env   *volattr.LayerEnv
	o     overlayPaths
	edits bool
	tel   tel.Telemetry
	packs func(ctl.LayerPacker)
	set   *sharedMounts
	// by is the limit that every cleanup of one publish shares. It begins with the first cleanup.
	by func() time.Time
}

func cleanupLimit() func() time.Time {
	return sync.OnceValue(func() time.Time { return time.Now().Add(lower.UnmountWait) })
}

// want is one layer to mount. A want with base set mounts the tree of base as a starting point for key.
type want struct{ key, base, id string }

func (w want) tree() string {
	if w.base != "" {
		return w.base
	}
	return w.key
}

// mountLayers mounts the layers under the overlay. A layer whose declared key has no row mounts the nearest layer of
// the same base key instead, as a starting point: it is no hit, and the caller must run its install over it. A volume
// with edits in upper mounts exactly the layers that its record names, because a copied-up file or a directory that
// upper created can depend on them.
func mountLayers(ctx context.Context, m mounter, e layerEnv) ([]*layerMount, error) {
	recorded, err := readKeys(e.o.layers)
	if err != nil {
		return nil, fmt.Errorf("the layer record of the volume is damaged: %w", err)
	}
	look := &lookups{left: lookupWait}
	defer look.record(ctx)
	var out []*layerMount
	var mounted []want
	fail := func(err error) ([]*layerMount, error) {
		for _, lm := range slices.Backward(out) {
			lm.abandon(m, e.set, e.tel, e.by())
		}
		return nil, err
	}
	add := func(lm *layerMount, w want) {
		lm.declared, lm.base, w.id = w.key, w.base, lm.tree
		out, mounted = append(out, lm), append(mounted, w)
	}
	if e.edits {
		for _, w := range recorded {
			lm, err := mountRecorded(ctx, m, e, look, len(out), w)
			if err != nil {
				logLookup(ctx, e.tel, err)
				return fail(transport.Wrap(transport.ErrUnavailable, "layer %s of the volume does not mount: %v", w.tree(), err))
			}
			add(lm, w)
		}
	} else {
		ds := declaredKeys(ctx, e)
		for i, r := range look.rows(ctx, m, e, ds) {
			d, err := ds[i], r.err
			var lm *layerMount
			if err == nil {
				lm, err = mountTree(ctx, m, e, len(out), d.key, r.row.Tree)
			}
			if err == nil {
				add(lm, want{key: d.key})
				continue
			}
			if !errors.Is(err, layerrow.ErrNotFound) {
				if !logLookup(ctx, e.tel, err) {
					e.tel.LogError(ctx, "a layer does not mount", err)
				}
				continue
			}
			e.tel.Log().InfoContext(ctx, "a declared layer has no row", e.tel.Corr.LogAttrs()...)
			if lm, w := mountBase(ctx, m, e, look, len(out), d, mounted); lm != nil {
				add(lm, w)
			}
		}
	}
	if err := writeKeys(e.o, mounted); err != nil {
		return fail(err)
	}
	return out, nil
}

// mountBase mounts the most recently used layer with the base key of d, as a starting point. It never mounts a layer
// twice, and tries the next row when one does not mount. A failed lookup mounts nothing.
func mountBase(ctx context.Context, m mounter, e layerEnv, look *lookups, i int, d declared, have []want) (*layerMount, want) {
	rows, err := look.byBase(ctx, m, e, d.base)
	if err != nil {
		logLookup(ctx, e.tel, err)
		return nil, want{}
	}
	for _, row := range rows {
		if row.Key == d.key || slices.ContainsFunc(have, func(w want) bool { return w.tree() == row.Key }) {
			continue
		}
		lm, err := mountLayer(ctx, m, e, look, i, row.Key)
		if err != nil {
			if !logLookup(ctx, e.tel, err) {
				e.tel.LogError(ctx, "a base layer does not mount", err)
			}
			continue
		}
		return lm, want{key: d.key, base: row.Key}
	}
	return nil, want{}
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

type declared struct {
	key, base string
	index     int
	roots     []string
}

func declaredKeys(ctx context.Context, e layerEnv) []declared {
	var out []declared
	for _, d := range allDeclared(ctx, e) {
		if !slices.ContainsFunc(out, func(x declared) bool { return x.key == d.key }) {
			out = append(out, d)
		}
	}
	return out
}

func allDeclared(ctx context.Context, e layerEnv) []declared {
	read := func(name string) (gitpack.SHA, error) {
		data, err := e.base.readFile(ctx, name)
		return gitpack.Hash(gitpack.Blob, data), err
	}
	var out []declared
	for _, d := range layerDecls(ctx, e) {
		key, err := layers.KeyOf(read, d)
		if err != nil {
			e.tel.LogError(ctx, "a layer declaration gives no key", err)
			continue
		}
		base, err := layers.BaseKeyOf(d)
		if err != nil {
			e.tel.LogError(ctx, "a layer declaration gives no base key", err)
			continue
		}
		out = append(out, declared{key: key, base: base, index: d.Index, roots: d.Roots})
	}
	return out
}

// startPacks hands the host the service that packs the declared layers of the merged view at
// target. It ends before the overlay unmounts, because a pack that reads the view keeps the mount busy.
func startPacks(e layerEnv, target string, y *layer) {
	st, ok := e.cfg.Store.(layers.Store)
	if !ok || e.packs == nil {
		return
	}
	root, err := os.OpenRoot(target)
	if err != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	svc := layers.New(ctx, layerpack.Files(root), st, layerpack.Limits{Files: 1 << 20, Bytes: 8 << 30}, layerDecls(ctx, e))
	svc.Tel = e.tel
	mounted := map[string]layers.Mount{}
	for _, lm := range y.extra {
		mounted[lm.declared] = layers.Mount{Hit: lm.base == "", Base: lm.base}
	}
	var infos []layers.MountInfo
	for _, d := range allDeclared(ctx, e) {
		infos = append(infos, layers.MountInfo{Index: d.index, Key: d.key, Mount: mounted[d.key], Roots: d.roots})
	}
	svc.SetMounts(mounted, infos)
	e.packs(svc)
	y.stopPacks = func() { cancel(); svc.Close(); _ = root.Close() }
}

func mountRecorded(ctx context.Context, m mounter, e layerEnv, look *lookups, i int, w want) (*layerMount, error) {
	if w.id != "" {
		return mountTree(ctx, m, e, i, w.tree(), w.id)
	}
	return mountLayer(ctx, m, e, look, i, w.tree())
}

func mountLayer(ctx context.Context, m mounter, e layerEnv, look *lookups, i int, key string) (*layerMount, error) {
	row, err := look.row(ctx, m, e, key)
	if err != nil {
		return nil, err
	}
	return mountTree(ctx, m, e, i, key, row.Tree)
}

func mountTree(ctx context.Context, m mounter, e layerEnv, i int, key, id string) (*layerMount, error) {
	tree, err := gitpack.ParseSHA(id)
	if err != nil {
		return nil, err
	}
	e.cfg.LayerKey = key
	ref, err := e.set.acquire(ctx, m, e, tree)
	if err != nil {
		return nil, err
	}
	lm := &layerMount{ref: ref, dir: e.o.layerDir(i), tree: tree.String()}
	undo := func(err error) (*layerMount, error) {
		lm.abandon(m, e.set, e.tel, e.by())
		return nil, err
	}
	if err := os.Mkdir(lm.dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return undo(err)
	}
	if err := m.bindReadOnly(ref.sh.dir, lm.dir); err != nil {
		return undo(err)
	}
	lm.mounted = true
	return lm, nil
}

var (
	layerKeyHex  = regexp.MustCompile(`^[0-9a-f]{64}$`)
	layerTreeHex = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

// readKeys reads the record, one layer on each line: the key of a layer that the volume mounted, or `base BASE KEY` for
// the tree of BASE that it mounted as a starting point for KEY. A volume with no record has no layers. Any other
// failure, and a line that is no key, fail, so a damaged record never mounts an edited upper directory with other layers.
func readKeys(file string) ([]want, error) {
	raw, err := os.ReadFile(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []want
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(line)
		var id string
		if n := len(f); n >= 3 && f[n-2] == "tree" && layerTreeHex.MatchString(f[n-1]) {
			id, f = f[n-1], f[:n-2]
		}
		switch {
		case len(f) == 0:
		case len(f) == 1 && layerKeyHex.MatchString(f[0]):
			out = append(out, want{key: f[0], id: id})
		case len(f) == 3 && f[0] == "base" && layerKeyHex.MatchString(f[1]) && layerKeyHex.MatchString(f[2]):
			out = append(out, want{key: f[2], base: f[1], id: id})
		default:
			return nil, fmt.Errorf("the record holds %q, which is no layer", line)
		}
	}
	return out, nil
}

func writeKeys(o overlayPaths, ws []want) error {
	lines := make([]string, len(ws))
	for i, w := range ws {
		lines[i] = w.key
		if w.base != "" {
			lines[i] = "base " + w.base + " " + w.key
		}
		if w.id != "" {
			lines[i] += " tree " + w.id
		}
	}
	if err := writeDurable(o.vol, o.layers, strings.Join(lines, "\n")); err != nil {
		return fmt.Errorf("record the layers: %w", err)
	}
	return nil
}
