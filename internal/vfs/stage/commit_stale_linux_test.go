//go:build linux

package stage_test

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/stage"
)

func TestACommitOfAStaleReplacesOnlyAStaleSocketOfTheUserAndHandsTheOtherBack(t *testing.T) {
	t.Parallel()
	uid := os.Getuid()
	file := func(t *testing.T, p string) {
		if err := os.WriteFile(p, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name, want string
		uid        int
		setup      func(*testing.T, string)
	}{
		{"missing", "", uid, func(*testing.T, string) {}},
		{"stale", "", uid, func(t *testing.T, p string) { bound(t, "unixpacket", p, false) }},
		{"live", "serves", uid, func(t *testing.T, p string) { bound(t, "unixpacket", p, true) }},
		{"file", "not a socket", uid, file},
		{"other user", "not a socket", uid + 1, func(t *testing.T, p string) { bound(t, "unixpacket", p, false) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			dir := privateDir(t)
			path := filepath.Join(dir, "h.sock")
			c.setup(t, path)
			before, _ := os.Lstat(path)
			st, err := stage.New("handoff socket", path, stage.Handoff, func(name string) (*net.UnixListener, error) {
				return net.ListenUnix("unixpacket", &net.UnixAddr{Name: name, Net: "unixpacket"})
			}, stage.Options{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { st.Abort(); _ = st.Close() })
			staged := filepath.Join(dir, filepath.Base(st.Addr().String()))
			err = st.CommitStale(c.uid)
			now, _ := os.Lstat(path)
			_, stagedErr := os.Lstat(staged)
			same := before != nil && now != nil && os.SameFile(before, now)
			switch {
			case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
				t.Fatalf("got %v, want an error with %q", err, c.want)
			case c.want != "" && (!same || stagedErr != nil):
				t.Fatalf("the refused commit changed the path (same=%v) or lost the staged name: %v", same, stagedErr)
			case c.want == "" && (err != nil || same || stagedErr == nil):
				t.Fatalf("err=%v same=%v staged=%v: want a replaced path and no staged name", err, same, stagedErr)
			}
		})
	}
}
