// Package hist keeps the recent history of one repository on the node: whole git packs of the commits, the trees and the
// small blobs that a history command reads. One process owns the directory and is its only writer. A pack becomes
// visible only after the process wrote and checked it, in one switch of the catalog.
package hist

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

// MinBytes is the smallest budget of a history directory.
const MinBytes = 256 << 20

// Budget is the budget of the history directories of a node: a tenth of the bound of the node cache, and at least MinBytes.
func Budget(cacheBytes int64) int64 { return max(cacheBytes/10, MinBytes) }

var (
	// ErrFull is the answer of Publish for a range that does not fit the budget even when the directory is empty.
	ErrFull = errors.New("hist: the range does not fit the budget")
	// ErrBad is the answer of Publish for packs that do not match their window.
	ErrBad = errors.New("hist: the packs do not match the window")
)

type Stats struct {
	Hits, Misses, BadObjects, BadPacks, FetchFailures, Evictions, Requests, Unsupported atomic.Int64
}

type sized struct {
	*os.File
	n int64
}

func (s sized) Size() int64 { return s.n }

type packFile struct {
	f     *os.File
	p     *gitpack.Pack
	name  string
	bytes int64
}

type rng struct {
	id      int
	commits []gitpack.SHA
	packs   []packFile
	bytes   int64
	last    atomic.Uint64
}

// Dir is the history of one repository.
type Dir struct {
	Stats Stats

	path string
	cap  int64
	tick atomic.Uint64
	pub  sync.Mutex
	hyd  chan struct{}
	// unsupportedAt is guarded by hyd.
	unsupportedAt time.Time

	mu     sync.RWMutex
	ranges []*rng
	next   int
	live   int64
	// reserved is the bytes of the ranges that Publish is writing.
	reserved int64
}

type catalogRange struct {
	ID      int      `json:"id"`
	Commits []string `json:"commits"`
	Packs   []string `json:"packs"`
}

type catalog struct {
	V      int            `json:"v"`
	Next   int            `json:"next"`
	Ranges []catalogRange `json:"ranges"`
}

const (
	catalogName = "catalog"
	stagingName = "staging"
	rangePrefix = "r-"
)

// Open reads the directory at path. It drops a range whose files are missing or do not match, and removes every file that
// the catalog does not name.
func Open(path string, capBytes int64) (_ *Dir, err error) {
	d := &Dir{path: path, cap: capBytes, hyd: make(chan struct{}, 1)}
	// A failure after the first range loaded would strand the pack descriptors, and a follower retries the open.
	defer func() {
		if err != nil {
			for _, r := range d.ranges {
				r.close()
			}
		}
	}()
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	_ = os.RemoveAll(filepath.Join(path, stagingName))
	if err := os.Mkdir(filepath.Join(path, stagingName), 0o700); err != nil {
		return nil, err
	}
	var c catalog
	if b, err := os.ReadFile(filepath.Join(path, catalogName)); err == nil {
		if json.Unmarshal(b, &c) != nil || c.V != 1 {
			c = catalog{}
			d.Stats.BadPacks.Add(1)
		}
	}
	d.next = c.Next
	kept := map[string]bool{catalogName: true, stagingName: true}
	changed := false
	for _, cr := range c.Ranges {
		r, err := d.load(cr)
		if err != nil {
			d.Stats.BadPacks.Add(1)
			changed = true
			continue
		}
		d.ranges = append(d.ranges, r)
		d.live += r.bytes
		for _, p := range r.packs {
			kept[p.name+".pack"], kept[p.name+".idx"] = true, true
		}
	}
	es, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	for _, e := range es {
		if !kept[e.Name()] {
			_ = os.RemoveAll(filepath.Join(path, e.Name()))
		}
	}
	if changed {
		if err := d.writeCatalog(); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// load checks every pack name before it opens a pack, so that a bad name leaves no descriptor open.
func (d *Dir) load(cr catalogRange) (*rng, error) {
	if len(cr.Commits) == 0 || len(cr.Packs) == 0 {
		return nil, ErrBad
	}
	r := &rng{id: cr.ID}
	for _, h := range cr.Commits {
		s, err := gitpack.ParseSHA(h)
		if err != nil {
			return nil, err
		}
		r.commits = append(r.commits, s)
	}
	for _, name := range cr.Packs {
		if strings.ContainsAny(name, "/\\") || !strings.HasPrefix(name, rangePrefix) {
			return nil, ErrBad
		}
	}
	for _, name := range cr.Packs {
		pf, err := d.openPack(name)
		if err != nil {
			r.close()
			return nil, err
		}
		r.packs = append(r.packs, pf)
		r.bytes += pf.bytes
	}
	return r, nil
}

func (d *Dir) openPack(name string) (packFile, error) {
	idx, err := os.ReadFile(filepath.Join(d.path, name+".idx"))
	if err != nil {
		return packFile{}, err
	}
	f, err := os.Open(filepath.Join(d.path, name+".pack"))
	if err != nil {
		return packFile{}, err
	}
	fi, err := f.Stat()
	if err != nil || fi.Size() < 32 {
		_ = f.Close()
		return packFile{}, ErrBad
	}
	var sum [20]byte
	if _, err := f.ReadAt(sum[:], fi.Size()-20); err != nil || len(idx) < 40 || string(idx[len(idx)-40:len(idx)-20]) != string(sum[:]) {
		_ = f.Close()
		return packFile{}, ErrBad
	}
	p, err := gitpack.NewPack(idx, sized{f, fi.Size()})
	if err != nil {
		_ = f.Close()
		return packFile{}, err
	}
	return packFile{f: f, p: p, name: name, bytes: fi.Size() + int64(len(idx))}, nil
}

func (r *rng) close() {
	for _, p := range r.packs {
		_ = p.f.Close()
	}
}

func (d *Dir) writeCatalog() error {
	c := catalog{V: 1, Next: d.next}
	for _, r := range d.ranges {
		cr := catalogRange{ID: r.id}
		for _, s := range r.commits {
			cr.Commits = append(cr.Commits, s.String())
		}
		for _, p := range r.packs {
			cr.Packs = append(cr.Packs, p.name)
		}
		c.Ranges = append(c.Ranges, cr)
	}
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	tmp := filepath.Join(d.path, stagingName, catalogName)
	if err := writeSynced(tmp, b); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(d.path, catalogName)); err != nil {
		return err
	}
	return syncDir(d.path)
}

func writeSynced(path string, b []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(path)
	}
	return err
}

func syncDir(p string) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}

// Bytes is the size of the packs and indexes that the directory holds.
func (d *Dir) Bytes() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.live
}

// Newest returns the newest commit of the newest range.
func (d *Dir) Newest() (gitpack.SHA, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if len(d.ranges) == 0 {
		return gitpack.SHA{}, false
	}
	return d.ranges[len(d.ranges)-1].commits[0], true
}

// Published is what a Publish made visible.
type Published struct {
	Objects int
	Bytes   int64
}

// Publish checks packs against the window, the commits newest first, and makes them visible together. It indexes each
// pack itself, so it trusts no index. Every commit that a pack holds must be in the window, and every commit of the window
// must be in a pack. When the budget is full it removes the ranges that were read least recently first.
func (d *Dir) Publish(ctx context.Context, window []gitpack.SHA, packs [][]byte) (Published, error) {
	d.pub.Lock()
	defer d.pub.Unlock()
	if len(window) == 0 {
		return Published{}, nil
	}
	inWindow := make(map[gitpack.SHA]bool, len(window))
	for _, s := range window {
		inWindow[s] = true
	}
	var raw int64
	for _, pk := range packs {
		raw += int64(len(pk))
	}
	if raw > d.cap {
		return Published{}, ErrFull
	}
	idxs := make([][]byte, len(packs))
	seen := map[gitpack.SHA]bool{}
	var need int64
	var objects int
	for i, pk := range packs {
		idx, objs, err := gitpack.IndexPack(ctx, pk)
		if err != nil {
			d.Stats.BadPacks.Add(1)
			return Published{}, fmt.Errorf("hist: %w", err)
		}
		for _, o := range objs {
			if o.Type != gitpack.Commit {
				continue
			}
			if !inWindow[o.Name] {
				d.Stats.BadPacks.Add(1)
				return Published{}, fmt.Errorf("%w: the commit %s is not in the window", ErrBad, o.Name)
			}
			seen[o.Name] = true
		}
		idxs[i] = idx
		objects += len(objs)
		need += int64(len(pk) + len(idx))
	}
	for _, s := range window {
		if !seen[s] {
			d.Stats.BadPacks.Add(1)
			return Published{}, fmt.Errorf("%w: the commit %s is in no pack", ErrBad, s)
		}
	}
	if need > d.cap {
		return Published{}, ErrFull
	}
	d.mu.Lock()
	for d.live+d.reserved+need > d.cap {
		i := d.lruLocked()
		if i < 0 {
			d.mu.Unlock()
			return Published{}, ErrFull
		}
		if err := d.dropLocked(i); err != nil {
			d.mu.Unlock()
			return Published{}, err
		}
		d.Stats.Evictions.Add(1)
	}
	d.reserved += need
	id := d.next
	d.next++
	d.mu.Unlock()
	r := &rng{id: id, commits: slices.Clone(window)}
	var written []string
	fail := func(err error) (Published, error) {
		r.close()
		for _, n := range written {
			_ = os.Remove(filepath.Join(d.path, n))
		}
		d.mu.Lock()
		d.reserved -= need
		d.mu.Unlock()
		return Published{}, err
	}
	for i, pk := range packs {
		name := fmt.Sprintf("%s%d-%d", rangePrefix, id, i)
		for ext, b := range map[string][]byte{".idx": idxs[i], ".pack": pk} {
			stage := filepath.Join(d.path, stagingName, name+ext)
			if err := writeSynced(stage, b); err != nil {
				return fail(err)
			}
			if err := os.Rename(stage, filepath.Join(d.path, name+ext)); err != nil {
				return fail(err)
			}
			written = append(written, name+ext)
		}
		pf, err := d.openPack(name)
		if err != nil {
			return fail(err)
		}
		r.packs = append(r.packs, pf)
		r.bytes += pf.bytes
	}
	if err := syncDir(d.path); err != nil {
		return fail(err)
	}
	d.mu.Lock()
	d.ranges = append(d.ranges, r)
	if err := d.writeCatalog(); err != nil {
		d.ranges = d.ranges[:len(d.ranges)-1]
		d.mu.Unlock()
		return fail(err)
	}
	d.live += r.bytes
	d.reserved -= need
	r.last.Store(d.tick.Add(1))
	d.mu.Unlock()
	return Published{Objects: objects, Bytes: r.bytes}, nil
}

func (d *Dir) lruLocked() int {
	best := -1
	for i, r := range d.ranges {
		if best < 0 || r.last.Load() < d.ranges[best].last.Load() {
			best = i
		}
	}
	return best
}

func (d *Dir) dropLocked(i int) error {
	r := d.ranges[i]
	d.ranges = slices.Delete(slices.Clone(d.ranges), i, i+1)
	if err := d.writeCatalog(); err != nil {
		d.ranges = slices.Insert(d.ranges, i, r)
		return err
	}
	d.live -= r.bytes
	r.close()
	for _, p := range r.packs {
		_ = os.Remove(filepath.Join(d.path, p.name+".pack"))
		_ = os.Remove(filepath.Join(d.path, p.name+".idx"))
	}
	return nil
}

func (d *Dir) quarantine(r *rng) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if i := slices.Index(d.ranges, r); i >= 0 {
		_ = d.dropLocked(i)
	}
}

// Object returns a held object. An object that fails to read or to hash gives a miss and removes its range.
func (d *Dir) Object(sha gitpack.SHA) (gitpack.Type, []byte, bool) {
	t, data, ok := d.find(sha)
	if ok {
		d.Stats.Hits.Add(1)
	} else {
		d.Stats.Misses.Add(1)
	}
	return t, data, ok
}

func (d *Dir) find(sha gitpack.SHA) (gitpack.Type, []byte, bool) {
	var bad *rng
	var t gitpack.Type
	var data []byte
	found := false
	d.mu.RLock()
	for i := len(d.ranges) - 1; i >= 0 && !found; i-- {
		r := d.ranges[i]
		for _, p := range r.packs {
			if !p.p.Has(sha) {
				continue
			}
			got, b, err := p.p.Get(sha)
			if err == nil && gitpack.Hash(got, b) == sha {
				r.last.Store(d.tick.Add(1))
				t, data, found = got, b, true
				break
			}
			bad = r
		}
	}
	d.mu.RUnlock()
	if bad != nil {
		d.Stats.BadObjects.Add(1)
		d.quarantine(bad)
	}
	return t, data, found
}

// maxWalkBytes is the bound of the decoded commit data of one walk, as the store applies it: the answer stops before the
// commit that would pass it, and the first commit is always returned.
const maxWalkBytes = 4 << 20

// Walk returns the raw commit and its ancestors, breadth first, parents in the order of the commit, each once and at most
// limit. It answers only when the directory holds every commit that the answer needs: a commit that is missing before the
// limit is a hole, and the caller reads the whole walk from the store.
func (d *Dir) Walk(commit gitpack.SHA, limit int) ([]gitpack.Object, bool) {
	var out []gitpack.Object
	bytes := 0
	seen := map[gitpack.SHA]bool{commit: true}
	queue := []gitpack.SHA{commit}
	for len(queue) > 0 && len(out) < limit {
		s := queue[0]
		queue = queue[1:]
		t, data, ok := d.find(s)
		if !ok || t != gitpack.Commit {
			d.Stats.Misses.Add(1)
			return nil, false
		}
		if bytes += len(data); bytes > maxWalkBytes && len(out) > 0 {
			break
		}
		out = append(out, gitpack.Object{Type: gitpack.Commit, Data: data})
		for _, p := range parents(data) {
			if !seen[p] {
				seen[p] = true
				queue = append(queue, p)
			}
		}
	}
	d.Stats.Hits.Add(1)
	return out, true
}

func parents(commit []byte) []gitpack.SHA {
	var out []gitpack.SHA
	for rest := commit; len(rest) > 0; {
		var line []byte
		line, rest, _ = bytes.Cut(rest, []byte("\n"))
		if len(line) == 0 {
			break
		}
		if h, ok := bytes.CutPrefix(line, []byte("parent ")); ok && len(h) == 40 {
			if s, err := gitpack.ParseSHA(string(h)); err == nil {
				out = append(out, s)
			}
		}
	}
	return out
}
