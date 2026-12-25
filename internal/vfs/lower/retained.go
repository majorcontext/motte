//go:build linux

package lower

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/vfs/tel"
)

// UnmountRetry is the pause between two tries to end a server that no volume waits for.
const UnmountRetry = 30 * time.Second

// Retained holds the servers that run on after their mounts are gone, because something that is not ours still uses the
// file system, and those whose mount a failed publish could not remove. No volume waits for them. An entry stands for a
// server and not for a path, because a new mount can have the directory of an old one. The zero value is ready.
type Retained struct {
	mu sync.Mutex
	m  map[*retainedServer]struct{}
}

type retainedServer struct{ dir string }

// Close runs closed, which frees what the server of the mount at dir uses: at once when running is nil, or when wait
// returns, which says that the server that still runs ended.
func (r *Retained) Close(dir string, tl tel.Telemetry, running error, wait, closed func()) {
	if running == nil {
		closed()
		return
	}
	s, since := &retainedServer{dir}, time.Now()
	r.mu.Lock()
	if r.m == nil {
		r.m = map[*retainedServer]struct{}{}
	}
	r.m[s] = struct{}{}
	r.mu.Unlock()
	tl.LogError(context.Background(), "a FUSE server runs on after the unmount of its volume", fmt.Errorf("%s: %w", dir, running))
	go func() {
		wait()
		closed()
		r.mu.Lock()
		delete(r.m, s)
		r.mu.Unlock()
		tl.Log().Info("a FUSE server ended late after the unmount of its volume", "dir", dir, "after", time.Since(since))
	}()
}

// Dirs returns the directories of the servers that run on, in no order.
func (r *Retained) Dirs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for s := range r.m {
		out = append(out, s.dir)
	}
	return out
}
