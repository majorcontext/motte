//go:build linux

package stage_test

import (
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/stage"
)

type commitRig struct {
	t                  *testing.T
	dir, path, staged  string
	st                 *stage.Stage
	l                  *net.UnixListener
	stagedFI, publicFI fs.FileInfo
}

func newCommitRig(t *testing.T) *commitRig {
	t.Helper()
	r := &commitRig{t: t, dir: privateDir(t)}
	r.path = filepath.Join(r.dir, "h.sock")
	return r
}

func (r *commitRig) stage() {
	r.t.Helper()
	r.publicFI, _ = os.Lstat(r.path)
	st, err := stage.New("handoff socket", r.path, stage.Handoff, func(name string) (*net.UnixListener, error) {
		return net.ListenUnix("unixpacket", &net.UnixAddr{Name: name, Net: "unixpacket"})
	}, stage.Options{})
	if err != nil {
		r.t.Fatal(err)
	}
	r.st, r.l = st, st.UnixListener
	r.t.Cleanup(func() { st.Abort(); _ = st.Close() })
	r.staged = filepath.Join(r.dir, filepath.Base(st.Addr().String()))
	if r.stagedFI, err = os.Lstat(r.staged); err != nil {
		r.t.Fatal(err)
	}
}

func (r *commitRig) published() {
	r.t.Helper()
	now, err := os.Lstat(r.path)
	if err != nil || !os.SameFile(now, r.stagedFI) {
		r.t.Fatalf("the public name is not the staged socket: %v", err)
	}
	if _, err := os.Lstat(r.staged); err == nil {
		r.t.Fatal("the staged name is left beside the path")
	}
	c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: r.path, Net: "unixpacket"})
	if err != nil {
		r.t.Fatalf("a client does not reach the staged listener: %v", err)
	}
	defer c.Close()
	if a, err := r.l.AcceptUnix(); err != nil {
		r.t.Fatalf("the listener of the stage never saw the client: %v", err)
	} else {
		_ = a.Close()
	}
}

func (r *commitRig) untouched() {
	r.t.Helper()
	if now, err := os.Lstat(r.path); err != nil || !os.SameFile(now, r.publicFI) {
		r.t.Fatalf("the refused commit changed the entry at the path: %v", err)
	}
	if now, err := os.Lstat(r.staged); err != nil || !os.SameFile(now, r.stagedFI) {
		r.t.Fatalf("the refused commit lost the staged name: %v", err)
	}
}

func TestACommitOfAStaleReplacesOnlyAStaleSocketOfTheUserAndMovesNothingElse(t *testing.T) {
	t.Parallel()
	uid := os.Getuid()
	for _, c := range []struct {
		name, want string
		uid        int
		setup      func(*testing.T, string)
	}{
		{"missing", "", uid, func(*testing.T, string) {}},
		{"stale", "", uid, func(t *testing.T, p string) { bound(t, "unixpacket", p, false) }},
		{"live", "serves", uid, func(t *testing.T, p string) { bound(t, "unixpacket", p, true) }},
		{"other user", "not a socket", uid + 1, func(t *testing.T, p string) { bound(t, "unixpacket", p, false) }},
		{"file", "not a socket", uid, func(t *testing.T, p string) {
			if err := os.WriteFile(p, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"directory", "not a socket", uid, func(t *testing.T, p string) {
			if err := os.Mkdir(p, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{"symlink", "not a socket", uid, func(t *testing.T, p string) {
			if err := os.Symlink(filepath.Join(filepath.Dir(p), "elsewhere"), p); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newCommitRig(t)
			c.setup(t, r.path)
			r.stage()
			err := r.st.CommitStale(c.uid)
			if c.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				r.published()
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v, want an error with %q", err, c.want)
			}
			r.untouched()
		})
	}
}

func TestACommitOfAStaleLeavesWhatAnotherWriterPublishedBetweenTheUnlinkAndTheRename(t *testing.T) {
	t.Parallel()
	r := newCommitRig(t)
	bound(t, "unixpacket", r.path, false)
	r.stage()
	var injected fs.FileInfo
	r.st.ForceUnlink(func(dfd int, name string, flags int) error {
		if err := unix.Unlinkat(dfd, name, flags); err != nil {
			return err
		}
		if err := os.WriteFile(r.path, []byte("theirs"), 0o600); err != nil {
			return err
		}
		injected, _ = os.Lstat(r.path)
		return nil
	})
	if err := r.st.CommitStale(os.Getuid()); !errors.Is(err, unix.EEXIST) {
		t.Fatalf("got %v, want EEXIST", err)
	}
	if now, err := os.Lstat(r.path); err != nil || injected == nil || !os.SameFile(now, injected) {
		t.Fatalf("the commit removed or replaced the entry that another writer published: %v", err)
	}
	if now, err := os.Lstat(r.staged); err != nil || !os.SameFile(now, r.stagedFI) {
		t.Fatalf("the refused commit lost the staged name: %v", err)
	}
}

func TestACommitOfAStalePublishesNothingWhenTheUnlinkFailsAndGoesOnWhenTheNameWasGone(t *testing.T) {
	t.Parallel()
	for _, gone := range []bool{false, true} {
		r := newCommitRig(t)
		bound(t, "unixpacket", r.path, false)
		r.stage()
		r.st.ForceUnlink(func(dfd int, name string, flags int) error {
			if !gone {
				return unix.EPERM
			}
			if err := unix.Unlinkat(dfd, name, flags); err != nil {
				return err
			}
			return unix.ENOENT
		})
		err := r.st.CommitStale(os.Getuid())
		if gone {
			if err != nil {
				t.Fatal(err)
			}
			r.published()
		} else if !errors.Is(err, unix.EPERM) {
			t.Fatalf("got %v, want EPERM", err)
		} else {
			r.untouched()
		}
	}
}
