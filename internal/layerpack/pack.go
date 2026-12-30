package layerpack

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"path"
	"strings"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

var (
	ErrUnsupported = errors.New("layerpack: entry cannot be stored in a tree")
	ErrChanged     = errors.New("layerpack: file changed while it was read")
	ErrTooLarge    = errors.New("layerpack: layer is over a limit")
	ErrEmpty       = errors.New("layerpack: roots hold no file")
)

// Store is the part of the object store that a pack needs. A PutObjects call that fails may have stored a prefix of its
// objects, because an adapter splits a batch into requests, and each request stores all its objects or none. A pack
// puts every blob before any tree, and every tree after the trees below it, in that order within a call, so any prefix
// that the store holds is closed: a tree that the store holds never names a missing object. Pack calls PutObjects and
// PutBlob from several goroutines at once while it puts blobs, and from one goroutine at a time while it puts trees.
// PutBlob can return before it stops reading r, so the caller never uses r again after a failure.
type Store interface {
	Has(ctx context.Context, shas []gitpack.SHA) ([]bool, error)
	PutObjects(ctx context.Context, objs []gitpack.Object) error
	PutBlob(ctx context.Context, sha gitpack.SHA, size int64, r io.Reader) error
}

type Limits struct{ Files, Bytes int64 }

type Options struct {
	// Mount is where the workspace mounts. An absolute symlink that points below it, outside every root, would
	// break in another workspace.
	Mount  string
	Roots  []string
	Limits Limits
	// Workers read files at once. Zero is 8.
	Workers int
	// BatchObjects is the most objects of one put. Zero is 4096.
	BatchObjects int
	// Uploads is the number of puts of blobs that run at once. Zero is 4.
	Uploads int
	// Progress, when set, receives the counts of the pack.
	Progress *Progress
}

// Progress counts what a pack has done so far. A caller reads it while the pack runs.
type Progress struct {
	Files, Bytes      atomic.Int64
	Uploaded, Skipped atomic.Int64
	// Objects and Batches count the objects that the pack put and the puts that held them, a blob put alone included.
	Objects, Batches atomic.Int64
}

type Result struct {
	Tree         gitpack.SHA
	Files, Bytes int64
}

const (
	batchBytes  = 48 << 20
	symlinkMode = 0o120000
	dirMode     = 0o40000
	maxDepth    = 1024
)

type node struct {
	name     string
	mode     uint32
	sha      gitpack.SHA
	size     int64
	path     string
	target   string
	children []*node
}

type packer struct {
	fsys  fs.FS
	st    Store
	o     Options
	files []*node
	// slots limits the puts of blobs that run at once, large blobs included.
	slots  chan struct{}
	prog   *Progress
	nfiles int64
	nbytes int64
}

// Pack stores the blobs, then the trees, of the files below Options.Roots in fsys, and returns the root tree. It
// keeps each root at its own path in the tree. A root that does not exist is skipped, and a directory with no file is
// left out.
func Pack(ctx context.Context, fsys fs.FS, st Store, o Options) (Result, error) {
	if o.Workers < 0 || o.BatchObjects < 0 || o.Uploads < 0 {
		return Result{}, errors.New("layerpack: negative workers, batch or uploads")
	}
	p := &packer{fsys: fsys, st: st, o: o, prog: cmp.Or(o.Progress, &Progress{})}
	root := &node{mode: dirMode}
	endWalk := phase(ctx, "vfs.layer.walk")
	for _, r := range o.Roots {
		if err := ctx.Err(); err != nil {
			endWalk(err)
			return Result{}, err
		}
		depth := strings.Count(r, "/") + 1
		if r == "." {
			depth = 0
		}
		if depth > maxDepth {
			err := fmt.Errorf("%w: directory depth exceeds %d", ErrTooLarge, maxDepth)
			endWalk(err)
			return Result{}, err
		}
		missing, err := linkedOnTheWay(ctx, fsys, r)
		if err != nil {
			endWalk(err)
			return Result{}, err
		}
		if missing {
			continue
		}
		d, err := p.dir(ctx, r, depth)
		if err != nil {
			endWalk(err, attribute.Int64("files", p.nfiles), attribute.Int64("bytes", p.nbytes))
			return Result{}, changed(err)
		}
		if d != nil {
			graft(root, strings.Split(r, "/"), d)
		}
	}
	endWalk(nil, attribute.Int64("files", p.nfiles), attribute.Int64("bytes", p.nbytes))
	if p.nfiles == 0 {
		return Result{}, ErrEmpty
	}
	endUpload := phase(ctx, "vfs.layer.upload")
	err := p.blobs(ctx)
	endUpload(err, p.prog.Attrs()...)
	if err != nil {
		return Result{}, changed(err)
	}
	endTrees := phase(ctx, "vfs.layer.trees")
	k := &sink{p: p, ctx: ctx}
	err = encode(root, k)
	if err == nil {
		err = k.flush()
	}
	endTrees(err, p.prog.Attrs()...)
	if err != nil {
		return Result{}, err
	}
	return Result{Tree: root.sha, Files: p.nfiles, Bytes: p.nbytes}, nil
}

// Attrs returns the counts as span attributes.
func (g *Progress) Attrs() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Int64("hashed_files", g.Files.Load()), attribute.Int64("hashed_bytes", g.Bytes.Load()),
		attribute.Int64("uploaded_bytes", g.Uploaded.Load()), attribute.Int64("skipped_bytes", g.Skipped.Load()),
		attribute.Int64("objects_put", g.Objects.Load()), attribute.Int64("batches", g.Batches.Load()),
	}
}

// phase starts a child span of ctx while the parent records, and does nothing else. A failed phase records the Go type
// of the error and never its text.
func phase(ctx context.Context, name string) func(err error, attrs ...attribute.KeyValue) {
	parent := trace.SpanFromContext(ctx)
	if !parent.IsRecording() {
		return func(error, ...attribute.KeyValue) {}
	}
	_, sp := parent.TracerProvider().Tracer("go.majorcontext.com/motte/internal/layerpack").Start(ctx, name)
	return func(err error, attrs ...attribute.KeyValue) {
		sp.SetAttributes(attrs...)
		if err != nil {
			sp.AddEvent("exception", trace.WithAttributes(attribute.String("exception.type", fmt.Sprintf("%T", err))))
			sp.SetStatus(codes.Error, "error")
		}
		sp.End()
	}
}

// changed reports a path that vanished after Pack saw it as a change of the file system.
func changed(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: %w", ErrChanged, err)
	}
	return err
}

func graft(parent *node, parts []string, d *node) {
	for _, name := range parts[:len(parts)-1] {
		var next *node
		for _, c := range parent.children {
			if c.name == name {
				next = c
			}
		}
		if next == nil {
			next = &node{name: name, mode: dirMode}
			parent.children = append(parent.children, next)
		}
		parent = next
	}
	d.name = parts[len(parts)-1]
	parent.children = append(parent.children, d)
}

// linkedOnTheWay reports whether the root r is missing, and fails with ErrUnsupported when r or a directory on its path
// is a symlink. A link that stays in the mount would still give the layer a path other than its name.
func linkedOnTheWay(ctx context.Context, fsys fs.FS, r string) (missing bool, err error) {
	for i := 0; i <= len(r); i++ {
		if i < len(r) && r[i] != '/' {
			continue
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		sub := r[:i]
		fi, err := fs.Lstat(fsys, sub)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			return true, nil
		case err == nil && fi.Mode()&fs.ModeSymlink != 0:
			return false, fmt.Errorf("%w: %s on the path of the root %s is a symlink", ErrUnsupported, sub, r)
		}
	}
	return false, nil
}

func (p *packer) dir(ctx context.Context, dir string, depth int) (*node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if depth > maxDepth {
		return nil, fmt.Errorf("%w: directory depth exceeds %d", ErrTooLarge, maxDepth)
	}
	ents, err := fs.ReadDir(p.fsys, dir)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d := &node{mode: dirMode}
	for _, e := range ents {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if gitpack.ControlName(e.Name()) {
			continue
		}
		n, err := p.entry(ctx, path.Join(dir, e.Name()), e, depth)
		if err != nil {
			return nil, err
		}
		if n == nil {
			continue
		}
		n.name = e.Name()
		d.children = append(d.children, n)
		if l := p.o.Limits; l.Files > 0 && p.nfiles > l.Files || l.Bytes > 0 && p.nbytes > l.Bytes {
			return nil, fmt.Errorf("%w: %d files, %d bytes", ErrTooLarge, p.nfiles, p.nbytes)
		}
	}
	if len(d.children) == 0 {
		return nil, nil
	}
	return d, nil
}

func (p *packer) entry(ctx context.Context, full string, e fs.DirEntry, depth int) (*node, error) {
	info, err := e.Info()
	if err != nil {
		return nil, err
	}
	m := info.Mode()
	switch {
	case m.IsDir():
		return p.dir(ctx, full, depth+1)
	case m&fs.ModeSymlink != 0:
		target, err := fs.ReadLink(p.fsys, full)
		if err != nil {
			return nil, err
		}
		if path.IsAbs(target) && p.insideMount(path.Clean(target)) {
			return nil, fmt.Errorf("%w: %s points to %s below the mount", ErrUnsupported, full, target)
		}
		return p.file(&node{mode: symlinkMode, target: target, size: int64(len(target))}), nil
	case m.IsRegular() && m&(fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky) == 0:
		n := &node{mode: 0o100644, size: info.Size(), path: full}
		if m&0o100 != 0 {
			n.mode = 0o100755
		}
		return p.file(n), nil
	}
	return nil, fmt.Errorf("%w: %s has the mode %v", ErrUnsupported, full, m)
}

func (p *packer) file(n *node) *node {
	p.files = append(p.files, n)
	p.nfiles++
	p.nbytes += n.size
	return n
}

func (p *packer) insideMount(target string) bool {
	if target != p.o.Mount && !strings.HasPrefix(target, p.o.Mount+"/") {
		return false
	}
	for _, r := range p.o.Roots {
		if root := p.o.Mount + "/" + r; target == root || strings.HasPrefix(target, root+"/") {
			return false
		}
	}
	return true
}

func (p *packer) blobs(ctx context.Context) error {
	p.slots = make(chan struct{}, cmp.Or(p.o.Uploads, 4))
	g, ctx := errgroup.WithContext(ctx)
	jobs := make(chan *node)
	objs := make(chan gitpack.Object)
	g.Go(func() error {
		defer close(jobs)
		for _, n := range p.files {
			select {
			case jobs <- n:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	workers := cmp.Or(p.o.Workers, 8)
	var running sync.WaitGroup
	running.Add(workers)
	for range workers {
		g.Go(func() error {
			defer running.Done()
			for n := range jobs {
				o, err := p.read(ctx, n)
				if err != nil {
					return err
				}
				if o.Data == nil {
					continue
				}
				select {
				case objs <- o:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		})
	}
	g.Go(func() error { running.Wait(); close(objs); return nil })
	g.Go(func() error {
		k := &sink{p: p, ctx: ctx, up: g}
		for o := range objs {
			if err := k.add(o); err != nil {
				return err
			}
		}
		return k.flush()
	})
	return g.Wait()
}

// read sets the SHA of a file. A blob that fits in memory is returned for the batch. A large blob is hashed as a
// stream and stored from its file at once, so no worker holds it.
func (p *packer) read(ctx context.Context, n *node) (gitpack.Object, error) {
	if n.mode == symlinkMode {
		data := []byte(n.target)
		n.sha = gitpack.Hash(gitpack.Blob, data)
		p.hashed(n.size)
		return gitpack.Object{Type: gitpack.Blob, Data: data}, nil
	}
	if n.size > gitpack.MaxObjectBytes {
		return gitpack.Object{}, p.large(ctx, n)
	}
	f, err := OpenRegular(ctx, p.fsys, n.path)
	if err != nil {
		return gitpack.Object{}, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, n.size+1))
	if err != nil {
		return gitpack.Object{}, err
	}
	if int64(len(data)) != n.size {
		return gitpack.Object{}, fmt.Errorf("%w: %s", ErrChanged, n.path)
	}
	n.sha = gitpack.Hash(gitpack.Blob, data)
	p.hashed(n.size)
	return gitpack.Object{Type: gitpack.Blob, Data: data}, nil
}

func (p *packer) acquire(ctx context.Context) error {
	select {
	case p.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *packer) release() { <-p.slots }

func (p *packer) hashed(size int64) {
	p.prog.Files.Add(1)
	p.prog.Bytes.Add(size)
}

// checked reads a file and compares its length and hash with the first read, so a file that changed between the
// two reads of a large blob fails as ErrChanged and never as a store error.
type checked struct {
	ctx  context.Context
	r    io.Reader
	h    hash.Hash
	n    int64
	size int64
	want gitpack.SHA
}

func newChecked(ctx context.Context, r io.Reader, size int64, want gitpack.SHA) *checked {
	c := &checked{ctx: ctx, r: r, h: sha1.New(), size: size, want: want}
	fmt.Fprintf(c.h, "blob %d\x00", size)
	return c
}

func (c *checked) Read(b []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := c.r.Read(b)
	c.n += int64(n)
	c.h.Write(b[:n])
	return n, err
}

func (c *checked) verify(name string) error {
	if _, err := io.Copy(io.Discard, c); err != nil {
		return err
	}
	var got gitpack.SHA
	c.h.Sum(got[:0])
	if c.n != c.size || got != c.want {
		return fmt.Errorf("%w: %s", ErrChanged, name)
	}
	return nil
}

func (p *packer) large(ctx context.Context, n *node) error {
	f, err := OpenRegular(ctx, p.fsys, n.path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	first := newChecked(ctx, f, n.size, gitpack.SHA{})
	if _, err := io.Copy(io.Discard, first); err != nil {
		return err
	}
	first.h.Sum(n.sha[:0])
	if first.n != n.size {
		return fmt.Errorf("%w: %s", ErrChanged, n.path)
	}
	p.hashed(n.size)
	have, err := p.st.Has(ctx, []gitpack.SHA{n.sha})
	if err != nil {
		return err
	}
	if have[0] {
		p.prog.Skipped.Add(n.size)
		return nil
	}
	again, err := OpenRegular(ctx, p.fsys, n.path)
	if err != nil {
		return err
	}
	defer func() { _ = again.Close() }()
	second := newChecked(ctx, again, n.size, n.sha)
	if err := p.acquire(ctx); err != nil {
		return err
	}
	err = p.st.PutBlob(ctx, n.sha, n.size, io.LimitReader(second, n.size))
	p.release()
	if err == nil {
		p.prog.Uploaded.Add(n.size)
		p.prog.Objects.Add(1)
		p.prog.Batches.Add(1)
	}
	if err != nil {
		if ctx.Err() == nil && p.differs(ctx, n) {
			return fmt.Errorf("%w: %s", ErrChanged, n.path)
		}
		return err
	}
	return second.verify(n.path)
}

// differs reads the file again through a handle of its own and reports whether its length or hash differ from the first
// read. The store client may still read the handle of the failed upload after it returned, so no state is shared.
func (p *packer) differs(ctx context.Context, n *node) bool {
	f, err := OpenRegular(ctx, p.fsys, n.path)
	if err != nil {
		return errors.Is(err, fs.ErrNotExist)
	}
	defer func() { _ = f.Close() }()
	c := newChecked(ctx, f, n.size, n.sha)
	return errors.Is(c.verify(n.path), ErrChanged)
}

// sink batches objects for the store. A batch never passes batchBytes or the object limit, except one object alone.
type sink struct {
	p     *packer
	ctx   context.Context
	batch []gitpack.Object
	held  int64
	// up, when set, runs the puts of full batches at once, in the group of the blob phase, so that a failed put cancels
	// the readers and the collector. Blobs go this way: no tree names a blob until every put
	// has ended. Trees go in order, one put at a time, so every prefix of the puts is closed.
	up *errgroup.Group
}

func (k *sink) add(o gitpack.Object) error {
	if len(k.batch) > 0 && (k.held+int64(len(o.Data)) > batchBytes || len(k.batch) >= cmp.Or(k.p.o.BatchObjects, 4096)) {
		if err := k.flush(); err != nil {
			return err
		}
	}
	k.batch, k.held = append(k.batch, o), k.held+int64(len(o.Data))
	return nil
}

func (k *sink) flush() error {
	objs := k.batch
	k.batch, k.held = nil, 0
	if len(objs) == 0 {
		return nil
	}
	if k.up != nil {
		if err := k.p.acquire(k.ctx); err != nil {
			return err
		}
		k.up.Go(func() error {
			defer k.p.release()
			return k.send(objs)
		})
		return nil
	}
	return k.send(objs)
}

func (k *sink) send(objs []gitpack.Object) error {
	shas := make([]gitpack.SHA, len(objs))
	for i, o := range objs {
		shas[i] = gitpack.Hash(o.Type, o.Data)
	}
	have, err := k.p.st.Has(k.ctx, shas)
	if err != nil {
		return err
	}
	var missing []gitpack.Object
	var up, skipped int64
	seen := map[gitpack.SHA]bool{}
	for i, o := range objs {
		switch {
		case have[i] || seen[shas[i]]:
			skipped += int64(len(o.Data))
		default:
			seen[shas[i]] = true
			missing = append(missing, o)
			up += int64(len(o.Data))
		}
	}
	k.p.prog.Skipped.Add(skipped)
	if len(missing) == 0 {
		return nil
	}
	if err := k.p.st.PutObjects(k.ctx, missing); err != nil {
		return err
	}
	k.p.prog.Uploaded.Add(up)
	k.p.prog.Objects.Add(int64(len(missing)))
	k.p.prog.Batches.Add(1)
	return nil
}

// encode hands each tree to the sink after the trees below it.
func encode(n *node, k *sink) error {
	es := make([]store.Entry, len(n.children))
	for i, c := range n.children {
		if c.mode == dirMode {
			if err := encode(c, k); err != nil {
				return err
			}
		}
		es[i] = store.Entry{Name: c.name, Mode: c.mode, SHA: c.sha, Size: c.size}
	}
	data := store.EncodeTree(es)
	if len(data) > gitpack.MaxObjectBytes {
		return fmt.Errorf("%w: a directory of %d entries needs a tree of %d bytes", ErrTooLarge, len(es), len(data))
	}
	n.sha = gitpack.Hash(gitpack.Tree, data)
	return k.add(gitpack.Object{Type: gitpack.Tree, Data: bytes.Clone(data)})
}
