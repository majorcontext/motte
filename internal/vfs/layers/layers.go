package layers

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"slices"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerkey"
	"go.majorcontext.com/motte/internal/layerpack"
	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

var (
	ErrInvalid = errors.New("layers: invalid declaration")
	ErrBusy    = errors.New("layers: too many packs at once")
	ErrClosed  = errors.New("layers: the workspace is closed")
)

const (
	maxInputBytes = 64 << 20
	maxActive     = 2
	maxRetained   = 16
)

type Tool struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Declaration is one layer of a workspace, with the platform, the mount path and the tool versions of its environment.
// Files are the paths of the install inputs, relative to the root of the tree. The service hashes them itself, so a
// caller cannot claim inputs that the files do not have.
type Declaration struct {
	Platform string   `json:"platform"`
	Mount    string   `json:"mount"`
	Roots    []string `json:"roots"`
	Tools    []Tool   `json:"tools"`
	Files    []string `json:"files"`
	// Index is the place of the layer in the layer file.
	Index int `json:"-"`
}

const (
	Running = "running"
	Done    = "done"
	Failed  = "failed"
	None    = "none"
)

type State struct {
	State        string
	Tree         string
	Files, Bytes int64
	Err          string
	// Hit is true when the daemon mounted the layer of this key at mount time. Base is the key of the layer that it
	// mounted as a starting point instead: the files of a base mount are no proof of the inputs, and the caller runs its
	// install. A key with a base is never a hit.
	Hit  bool
	Base string
	// Hashed, Uploaded and Skipped count the work of the pack, which a running pack updates.
	HashedFiles, HashedBytes, UploadedBytes, SkippedBytes int64
}

type Store interface {
	layerpack.Store
	PutLayer(ctx context.Context, key, base, tree string, files, bytes int64) (layerrow.Row, error)
	Layer(ctx context.Context, key string) (layerrow.Row, error)
}

// Service packs layers of the merged view of one workspace, at most maxActive at a time, and keeps the state of at
// most maxRetained packs. A state that it dropped is read again from the stored row.
type Service struct {
	fsys   fs.FS
	store  Store
	limits layerpack.Limits
	ctx    context.Context
	// Tel carries the logger and the tracer of the node daemon. The zero value logs and traces nothing.
	Tel   tel.Telemetry
	decls []Declaration

	mu       sync.Mutex
	mounts   map[string]Mount
	infos    []MountInfo
	jobs     map[string]*job
	active   int
	requests int
	closing  bool
	wg       sync.WaitGroup
}

type job struct {
	prog  *layerpack.Progress
	state State
	done  chan struct{}
}

// New returns the service of the merged view fsys. The packs end when ctx ends.
func New(ctx context.Context, fsys fs.FS, st Store, limits layerpack.Limits, decls []Declaration) *Service {
	return &Service{fsys: fsys, store: st, limits: limits, ctx: ctx, decls: decls, jobs: map[string]*job{}}
}

// ErrIndex is a layer index that the commit does not declare.
var ErrIndex = errors.New("layers: no such layer")

// PackDeclared starts the pack of the layer at index in the file, or of every declared layer when index is nil, and
// returns the keys in the order of the file. A layer that Resolve left out has no key. A commit with no layers gives none.
func (s *Service) PackDeclared(ctx context.Context, index *int) ([]string, error) {
	ctx, done, err := s.admit(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	decls := s.decls
	if index != nil {
		decls = nil
		for _, d := range s.decls {
			if d.Index == *index {
				decls = []Declaration{d}
			}
		}
		if decls == nil {
			return nil, fmt.Errorf("%w: %d is not declared, or its tools have no version", ErrIndex, *index)
		}
	}
	keys := []string{}
	for _, d := range decls {
		key, err := s.pack(ctx, d)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// Close refuses new requests, and waits for every request and pack to end. The owner ends the context of New first.
// A pack that reads the merged view keeps its mount busy, so the owner closes before it unmounts.
func (s *Service) Close() {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.wg.Wait()
}

// admit counts a request before it touches the store or the file system, so Close waits for it. The context of the
// request also ends with the context of the service.
func (s *Service) admit(ctx context.Context) (context.Context, func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.ctx.Err() != nil {
		return nil, nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if s.requests >= maxActive {
		return nil, nil, ErrBusy
	}
	s.requests++
	s.wg.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.ctx, cancel)
	return ctx, func() {
		stop()
		cancel()
		s.mu.Lock()
		s.requests--
		s.mu.Unlock()
		s.wg.Done()
	}, nil
}

// Key hashes the declared input files and returns the key of the layer.
func (s *Service) Key(d Declaration) (string, error) {
	ctx, done, err := s.admit(s.ctx)
	if err != nil {
		return "", err
	}
	defer done()
	return s.key(ctx, d)
}

func (s *Service) key(ctx context.Context, d Declaration) (string, error) {
	buf := make([]byte, 128<<10)
	return KeyOf(func(name string) (gitpack.SHA, error) {
		f, err := layerpack.OpenRegular(ctx, s.fsys, name)
		if err != nil {
			return gitpack.SHA{}, err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return gitpack.SHA{}, err
		}
		if info.Size() < 0 || info.Size() > maxInputBytes {
			return gitpack.SHA{}, ErrInvalid
		}
		h := sha1.New()
		fmt.Fprintf(h, "blob %d\x00", info.Size())
		n, err := io.CopyBuffer(h, io.LimitReader(f, info.Size()), buf)
		if err != nil {
			return gitpack.SHA{}, err
		}
		after, err := f.Stat()
		if err != nil {
			return gitpack.SHA{}, err
		}
		if n != info.Size() || after.Size() != info.Size() {
			return gitpack.SHA{}, ErrInvalid
		}
		var sha gitpack.SHA
		h.Sum(sha[:0])
		return sha, ctx.Err()
	}, d)
}

// BaseKeyOf returns the base key of the layer that d declares: its key without the input files.
func BaseKeyOf(d Declaration) (string, error) {
	in := layerkey.Inputs{Platform: d.Platform, Mount: d.Mount, Roots: d.Roots}
	for _, t := range d.Tools {
		in.Tools = append(in.Tools, layerkey.Tool{Name: t.Name, Version: t.Version})
	}
	base, err := in.BaseKey()
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return base, nil
}

// KeyOf is Key over any reader of the input files, such as the tree of a commit.
func KeyOf(read func(name string) (gitpack.SHA, error), d Declaration) (string, error) {
	in := layerkey.Inputs{Platform: d.Platform, Mount: d.Mount, Roots: d.Roots}
	for _, t := range d.Tools {
		in.Tools = append(in.Tools, layerkey.Tool{Name: t.Name, Version: t.Version})
	}
	for _, name := range d.Files {
		sha, err := read(name)
		if err != nil {
			return "", fmt.Errorf("%w: input file %s: %w", ErrInvalid, name, err)
		}
		in.Files = append(in.Files, layerkey.File{Path: name, SHA: sha.String()})
	}
	key, err := in.Key()
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return key, nil
}

// Mount says how the daemon mounted the layer of a declared key.
type Mount struct {
	Hit  bool
	Base string
}

type MountInfo struct {
	Index int
	Key   string
	Mount
	Roots []string
}

// SetMounts must run before the first request. mounted holds every key that the daemon mounted, and State reports it,
// also for a key that the commit no longer declares (a volume with edits remounts its record). declared has one entry
// for each declaration with a key, duplicates included.
func (s *Service) SetMounts(mounted map[string]Mount, declared []MountInfo) {
	s.mu.Lock()
	s.infos, s.mounts = slices.Clone(declared), maps.Clone(mounted)
	s.mu.Unlock()
}

func (s *Service) Mounts() []MountInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]MountInfo, len(s.infos))
	for i, in := range s.infos {
		in.Roots = slices.Clone(in.Roots)
		out[i] = in
	}
	return out
}

func (s *Service) MountOf(key string) Mount {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mounts[key]
}

func (s *Service) mounted(st State, key string) State {
	m := s.mounts[key]
	st.Hit, st.Base = m.Hit, m.Base
	return st
}

func (s *Service) live(key string) bool {
	j := s.jobs[key]
	return j != nil && j.state.State != Failed
}

// Pack starts the pack of the layer that d declares and returns its key. It starts nothing when a pack of the key
// runs or is done, or when the store has the row. A failed pack starts again. A failed lookup is an error, because
// it does not show that the row is absent.
func (s *Service) Pack(ctx context.Context, d Declaration) (string, error) {
	ctx, done, err := s.admit(ctx)
	if err != nil {
		return "", err
	}
	defer done()
	return s.pack(ctx, d)
}

func (s *Service) pack(ctx context.Context, d Declaration) (string, error) {
	d.Roots, d.Tools, d.Files = slices.Clone(d.Roots), slices.Clone(d.Tools), slices.Clone(d.Files)
	key, err := s.key(ctx, d)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	live := s.live(key)
	s.mu.Unlock()
	if live {
		return key, nil
	}
	row, err := s.store.Layer(ctx, key)
	if err != nil && !errors.Is(err, layerrow.ErrNotFound) {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live(key) {
		return key, nil
	}
	if s.ctx.Err() != nil {
		return "", ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err == nil {
		s.jobs[key] = &job{state: State{State: Done, Tree: row.Tree, Files: row.Files, Bytes: row.Bytes}, done: closed()}
		s.evict()
		return key, nil
	}
	if s.active >= maxActive {
		return "", ErrBusy
	}
	j := &job{state: State{State: Running}, prog: &layerpack.Progress{}, done: make(chan struct{})}
	s.jobs[key] = j
	s.active++
	s.evict()
	s.wg.Add(1)
	go s.run(key, j, d)
	return key, nil
}

func (s *Service) evict() {
	for k, j := range s.jobs {
		if len(s.jobs) <= maxRetained {
			return
		}
		if j.state.State != Running {
			delete(s.jobs, k)
		}
	}
}

func closed() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}

func (s *Service) finish(j *job, st State) {
	s.mu.Lock()
	j.state = st
	s.active--
	s.mu.Unlock()
	close(j.done)
}

// run packs, then reads the input files again and fails with no row when the key differs: a lockfile that changed
// during the pack would name a layer that its key does not describe. A change that reverts before the second read goes
// unseen.
func (s *Service) run(key string, j *job, d Declaration) {
	defer s.wg.Done()
	start := time.Now()
	ctx, span := s.Tel.StartRoot(s.ctx, "vfs.layer.pack", attribute.String("key_prefix", key[:8]))
	res, err := layerpack.Pack(ctx, s.fsys, s.store, layerpack.Options{Mount: d.Mount, Roots: d.Roots, Limits: s.limits, Progress: j.prog})
	if err == nil {
		var again string
		if again, err = s.key(ctx, d); err != nil {
			err = &inputsReadError{err}
		} else if again != key {
			err = fmt.Errorf("%w: %w", layerpack.ErrChanged, errInputsChanged)
		}
	}
	var row layerrow.Row
	if err == nil {
		var base string
		if base, err = BaseKeyOf(d); err == nil {
			row, err = s.store.PutLayer(ctx, key, base, res.Tree.String(), res.Files, res.Bytes)
		}
	}
	st := State{State: Done, Tree: row.Tree, Files: row.Files, Bytes: row.Bytes}
	if err != nil {
		st = State{State: Failed, Err: err.Error()}
	}
	st.HashedFiles, st.HashedBytes = j.prog.Files.Load(), j.prog.Bytes.Load()
	st.UploadedBytes, st.SkippedBytes = j.prog.Uploaded.Load(), j.prog.Skipped.Load()
	attrs := append(j.prog.Attrs(), attribute.String("outcome", st.State))
	line := []any{"key", key, "state", st.State, "files", j.prog.Files.Load(), "bytes", j.prog.Bytes.Load(),
		"uploaded", j.prog.Uploaded.Load(), "skipped", j.prog.Skipped.Load(), "duration_ms", time.Since(start).Milliseconds()}
	if err != nil {
		class, text := failure(err)
		attrs = append(attrs, attribute.String("error_class", class))
		line = append(line, "error_class", class, "error", text)
	}
	tel.FinishTyped(span, err, attrs...)
	s.Tel.Log().InfoContext(ctx, "layer pack", line...)
	s.finish(j, st)
}

// Wait blocks until the pack of key ends, and returns its state. It returns at once for a key with no pack.
func (s *Service) Wait(ctx context.Context, key string) State {
	s.mu.Lock()
	j := s.jobs[key]
	s.mu.Unlock()
	if j == nil {
		return s.State(ctx, key)
	}
	select {
	case <-j.done:
	case <-ctx.Done():
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return j.state
}

// State reports the pack of key. A key without a pack is Done when the store has its row.
func (s *Service) State(ctx context.Context, key string) State {
	s.mu.Lock()
	j := s.jobs[key]
	var st State
	if j != nil {
		st = j.state
	}
	s.mu.Unlock()
	if j != nil {
		if j.prog != nil {
			st.HashedFiles, st.HashedBytes = j.prog.Files.Load(), j.prog.Bytes.Load()
			st.UploadedBytes, st.SkippedBytes = j.prog.Uploaded.Load(), j.prog.Skipped.Load()
		}
		return s.withMount(st, key)
	}
	row, err := s.store.Layer(ctx, key)
	if err != nil {
		if !errors.Is(err, layerrow.ErrNotFound) {
			return s.withMount(State{State: Failed, Err: err.Error()}, key)
		}
		return s.withMount(State{State: None}, key)
	}
	return s.withMount(State{State: Done, Tree: row.Tree, Files: row.Files, Bytes: row.Bytes}, key)
}

func (s *Service) withMount(st State, key string) State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mounted(st, key)
}
