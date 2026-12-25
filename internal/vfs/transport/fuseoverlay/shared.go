//go:build linux

package fuseoverlay

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

var (
	_ store.Store             = (*refStore)(nil)
	_ store.BlobStreamer      = (*refStore)(nil)
	_ store.BlobStreamBatcher = (*refStore)(nil)
	_ store.TreeIndexer       = (*refStore)(nil)
)

type sharedKey struct {
	tree     string
	time     int64
	uid, gid uint32
}

type sharedMounts struct {
	mu sync.Mutex
	m  map[sharedKey]*shared
}

type shared struct {
	key     sharedKey
	dir     string
	refs    *refStore
	n       int
	ready   chan struct{}
	err     error
	lower   lowerLayer
	mounted bool
	// ending is set when the last reference goes. A teardown that failed can leave the mount gone and the entry in the
	// map, so an entry that ends takes no new reference: a bind of its directory would be an empty layer.
	ending, ended bool
	// down is open while one call tears the entry down, without sharedMounts.mu: a server that hangs holds only its own
	// layer. Only that call uses lower and mounted then.
	down chan struct{}
}

type sharedRef struct {
	sh   *shared
	r    *storeRef
	done bool
}

func sharedRoot(o overlayPaths) string {
	return filepath.Join(filepath.Dir(filepath.Dir(o.vol)), "shared")
}

func (s *sharedMounts) acquire(ctx context.Context, m mounter, e layerEnv, tree gitpack.SHA) (*sharedRef, error) {
	k := sharedKey{tree.String(), e.base.time().UnixNano(), e.cfg.UID, e.cfg.GID}
	for {
		s.mu.Lock()
		if s.m == nil {
			s.m = map[sharedKey]*shared{}
		}
		sh, ok := s.m[k]
		if ok && sh.ending {
			err := s.end(ctx, sh, time.Now().Add(lower.UnmountWait))
			s.mu.Unlock()
			if err != nil {
				return nil, transport.Wrap(transport.ErrUnavailable, "the last mount of the shared layer %s has not ended: %v", k.tree, err)
			}
			continue
		}
		if !ok {
			name := k.tree + "-" + strconv.FormatInt(k.time, 10) + "-" + strconv.Itoa(int(k.uid)) + "-" + strconv.Itoa(int(k.gid))
			sh = &shared{key: k, dir: filepath.Join(sharedRoot(e.o), name), refs: &refStore{}, ready: make(chan struct{})}
			s.m[k] = sh
		}
		ref := &sharedRef{sh: sh, r: sh.refs.add(e.o.vol, e.cfg.Store)}
		sh.n++
		n := sh.n
		s.mu.Unlock()
		if !ok {
			sh.err = sh.open(ctx, m, e, tree)
			if sh.err != nil {
				s.mu.Lock()
				if s.m[k] == sh {
					delete(s.m, k)
				}
				s.mu.Unlock()
			}
			close(sh.ready)
		} else {
			select {
			case <-sh.ready:
			case <-ctx.Done():
				if s.dropOpening(ref) {
					return nil, ctx.Err()
				}
			}
		}
		if sh.err == nil {
			e.tel.Log().InfoContext(ctx, "a volume holds a shared layer mount", "tree", k.tree, "tree_time", k.time, "references", n, "hit", ok)
			return ref, nil
		}
		s.drop(ref)
		if !ok || ctx.Err() != nil {
			return nil, sh.err
		}
	}
}

// dropOpening gives a reference to a layer up while the volume that opens it holds its own. A layer that is open already
// can have lost its other references, and then only release ends its mount: the reference stays with the caller.
func (s *sharedMounts) dropOpening(r *sharedRef) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-r.sh.ready:
		return false
	default:
	}
	s.dropLocked(r)
	return true
}

func (s *sharedMounts) drop(r *sharedRef) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropLocked(r)
}

func (s *sharedMounts) dropLocked(r *sharedRef) {
	if !r.done {
		r.done = true
		r.sh.refs.remove(r.r)
		r.sh.n--
	}
}

func (sh *shared) open(ctx context.Context, m mounter, e layerEnv, tree gitpack.SHA) error {
	ents, err := m.mounts()
	if err != nil {
		return fmt.Errorf("read mountinfo: %w", err)
	}
	for _, en := range ents {
		if en.Mountpoint == sh.dir {
			if err := unmountLower(m, sh.dir); err != nil {
				return err
			}
			break
		}
	}
	cfg := sharedConfig(e.cfg, sh.refs)
	cfg.Tree, cfg.TreeTime, cfg.Prefetch = tree, e.base.time(), true
	ctx = context.WithoutCancel(ctx)
	ll, err := m.openLower(ctx, cfg)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(sh.dir, 0o700); err != nil {
		ll.close()
		return err
	}
	if err := ll.mount(ctx, sh.dir); err != nil {
		ll.close()
		return err
	}
	sh.lower, sh.mounted = ll, true
	return nil
}

func (sh *shared) teardown(by time.Time) error {
	if sh.mounted {
		if err := sh.lower.unmount(by); err != nil {
			return err
		}
		sh.mounted = false
	}
	if sh.lower != nil {
		sh.lower.close()
		sh.lower = nil
	}
	_ = os.Remove(sh.dir)
	return nil
}

// end tears down a mount without a reference, and a failure leaves it to the next call. The caller holds s.mu, which end
// gives up while it waits for another teardown of sh, for as long as ctx allows, and while it tears sh down.
func (s *sharedMounts) end(ctx context.Context, sh *shared, by time.Time) error {
	sh.ending = true
	for sh.down != nil {
		down := sh.down
		s.mu.Unlock()
		select {
		case <-down:
		case <-ctx.Done():
		}
		s.mu.Lock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if sh.ended {
		return nil
	}
	sh.down = make(chan struct{})
	s.mu.Unlock()
	err := sh.teardown(by)
	s.mu.Lock()
	close(sh.down)
	sh.down = nil
	if err != nil {
		return err
	}
	sh.ended = true
	if s.m[sh.key] == sh {
		delete(s.m, sh.key)
	}
	return nil
}

func (s *sharedMounts) release(tl tel.Telemetry, r *sharedRef, by time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sh := r.sh
	s.dropLocked(r)
	if sh.n > 0 || sh.ended {
		return nil
	}
	if err := s.end(context.Background(), sh, by); err != nil {
		return err
	}
	tl.Log().InfoContext(context.Background(), "a shared layer mount closes", "tree", sh.key.tree, "tree_time", sh.key.time)
	return nil
}

func (s *sharedMounts) reclaim(m mounter, ents []mountEntry, o overlayPaths) error {
	root := sharedRoot(o)
	s.mu.Lock()
	defer s.mu.Unlock()
	var first error
	live := map[string]bool{}
	for _, sh := range s.m {
		live[sh.dir] = true
	}
	for _, e := range ents {
		if filepath.Dir(e.Mountpoint) == root && e.FSType == "fuse.motte-vfs" && !live[e.Mountpoint] {
			if err := unmountLower(m, e.Mountpoint); err != nil && first == nil {
				first = err
			}
		}
	}
	return first
}
