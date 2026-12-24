//go:build linux

package repos

import (
	"context"
	"sync"
	"syscall"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/vfs/lower"
)

// tree is one attached repository. A tree that a takeover brought has a state and no vfs until a request needs it.
type tree struct {
	f      *FS
	number uint64
	claims grant.Claims

	mu     sync.Mutex
	vfs    *lower.VFS
	bridge *lower.TreeBridge
	state  *lower.TreeState
	flight *reopen
}

type reopen struct {
	done  chan struct{}
	errno syscall.Errno
}

// open returns the bridge of the tree. The requests that need a tree which is not open share one attempt, and the
// next request after a failure starts another.
func (t *tree) open(ctx context.Context) (*lower.TreeBridge, syscall.Errno) {
	for {
		t.mu.Lock()
		if t.bridge == nil && t.vfs != nil {
			b, err := t.vfs.NewTreeBridge(t.number, ttl, nil)
			if err != nil {
				t.mu.Unlock()
				return nil, syscall.EIO
			}
			t.bridge = b
		}
		if t.bridge != nil {
			defer t.mu.Unlock()
			return t.bridge, 0
		}
		r := t.flight
		if r == nil {
			if r = t.f.reopen(t); r == nil {
				t.mu.Unlock()
				return nil, syscall.EIO
			}
			t.flight = r
		}
		t.mu.Unlock()
		select {
		case <-r.done:
			if r.errno != 0 {
				return nil, r.errno
			}
		case <-ctx.Done():
			return nil, syscall.EINTR
		}
	}
}

// reopen opens the tree under the context of the file system, so that the end of one request does not fail the others.
func (f *FS) reopen(t *tree) *reopen {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	r := &reopen{done: make(chan struct{})}
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		defer close(r.done)
		v, errno := f.open(t.claims)
		t.mu.Lock()
		defer t.mu.Unlock()
		t.flight = nil
		if r.errno = errno; errno != 0 {
			return
		}
		b, err := v.NewTreeBridge(t.number, ttl, t.state)
		if err != nil {
			f.cfg.Telemetry.LogError(f.ctx, "an attached repository changed", err)
			v.Close()
			r.errno = syscall.EIO
			return
		}
		t.vfs, t.bridge, t.state = v, b, nil
	}()
	return r
}

// release forgets an open file. It opens no tree, because the kernel waits for no answer.
func (t *tree) release(fh, id uint64) (*lower.TreeBridge, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.bridge == nil && t.state != nil {
		t.state.Release(fh, id)
	}
	return t.bridge, t.bridge != nil
}

func (t *tree) opened() *lower.TreeBridge {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.bridge
}

// marshal returns the node table and the open files of the tree, also when no request opened it since a takeover.
func (t *tree) marshal(ctx context.Context) ([]byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.bridge == nil && t.state == nil {
		b, err := t.vfs.NewTreeBridge(t.number, ttl, nil)
		if err != nil {
			return nil, err
		}
		t.bridge = b
	}
	s := t.state
	if s == nil {
		s = t.bridge.State()
	}
	return s.Marshal(ctx)
}

func (t *tree) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.vfs != nil {
		t.vfs.Close()
		t.vfs = nil
	}
}
