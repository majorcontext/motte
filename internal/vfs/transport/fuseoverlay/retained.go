//go:build linux

package fuseoverlay

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/vfs/tel"
)

const retainedRetry = 30 * time.Second

// retainedServers holds the servers that run on after their mounts are gone, because something that is not ours still
// uses the file system, and those whose mount a failed publish could not remove. No volume waits for them. An
// entry stands for a server and not for a path, because a new mount can have the directory of an old one.
type retainedServers struct {
	mu sync.Mutex
	m  map[*retainedServer]struct{}
}

type retainedServer struct{ dir string }

// closeLower runs closed, which frees what the server of l uses: at once, or when the server that still runs ends.
func (r *retainedServers) closeLower(dir string, tl tel.Telemetry, l lowerLayer, running error, closed func()) {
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
		l.waitEnd()
		closed()
		r.mu.Lock()
		delete(r.m, s)
		r.mu.Unlock()
		tl.Log().Info("a FUSE server ended late after the unmount of its volume", "dir", dir, "after", time.Since(since))
	}()
}

// Retained returns the directories of the servers that no volume has: those that run on after their unmount, and those of
// a mount that could not be removed.
func (t *Transport) Retained() []string {
	var out []string
	t.shared.mu.Lock()
	defer t.shared.mu.Unlock()
	for _, sh := range t.shared.m {
		if sh.stuck {
			out = append(out, sh.dir)
		}
	}
	r := &t.shared.retained
	r.mu.Lock()
	defer r.mu.Unlock()
	for s := range r.m {
		out = append(out, s.dir)
	}
	slices.Sort(out)
	return out
}
