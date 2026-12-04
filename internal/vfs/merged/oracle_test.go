package merged_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/testdata/overlaykit"
	"github.com/majorcontext/motte/internal/vfs/upperdir/simkit"
	"github.com/majorcontext/tools/testcount"
)

// materialize writes the merged view below dir.
func (x *fx) materialize(dir string) {
	x.t.Helper()
	var walk func(h merged.Handle, path string)
	walk = func(h merged.Handle, path string) {
		es, err := x.fs.ReadDir(x.t.Context(), h)
		ok(x.t, err)
		for _, de := range es {
			e, err := x.fs.Lookup(x.t.Context(), h, de.Name)
			ok(x.t, err)
			p := filepath.Join(path, de.Name)
			switch e.Kind {
			case merged.KindDir:
				ok(x.t, os.Mkdir(p, 0o755))
				walk(e.Handle, p)
			case merged.KindSymlink:
				target, err := x.fs.ReadLink(x.t.Context(), e.Handle)
				ok(x.t, err)
				ok(x.t, os.Symlink(target, p))
			case merged.KindFile:
				b, err := x.fs.Read(x.t.Context(), e.Handle, 0, int(e.Size))
				ok(x.t, err)
				ok(x.t, os.WriteFile(p, b, 0o644))
				ok(x.t, os.Chmod(p, os.FileMode(e.Mode&0o777)))
			}
			x.fs.Forget(e.Handle)
		}
	}
	walk(merged.RootHandle, dir)
}

// applyPlain replays one operation of the script on a plain directory.
func applyPlain(t *testing.T, dir, op string) {
	t.Helper()
	f := strings.Fields(op)
	p := filepath.Join(dir, f[1])
	switch f[0] {
	case "write":
		ok(t, os.WriteFile(p, []byte("w"), 0o644))
	case "chmod":
		st, err := os.Stat(p)
		ok(t, err)
		ok(t, os.Chmod(p, st.Mode().Perm()^0o100))
	case "rm":
		ok(t, os.Remove(p))
	case "mkdir":
		ok(t, os.Mkdir(p, 0o755))
	case "mvfile", "mvdir":
		ok(t, os.Rename(p, filepath.Join(dir, f[2])))
	}
}

// The merged view, written out, and a plain directory that followed the same operations, have the same git
// tree: the check that no rule of the view differs from what a file system does.
func TestMergedViewEqualsAPlainDirectory(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	for seed := uint64(0); seed < 25; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			t.Parallel()
			s := simkit.New(seed)
			x := newFx(t, simLeaves())
			tmp := t.TempDir()
			git := func(name string, args ...string) *exec.Cmd { return testcount.Command(t, name, args...) }
			plain, err := overlaykit.NewShadow(filepath.Join(tmp, "p.git"), filepath.Join(tmp, "plain"), git)
			ok(t, err)
			view, err := overlaykit.NewShadow(filepath.Join(tmp, "v.git"), filepath.Join(tmp, "view"), git)
			ok(t, err)
			x.materialize(plain.Shadow)
			var ops []string
			for range 30 {
				op := s.Step()
				if op == "" {
					continue
				}
				ops = append(ops, op)
				x.apply(op)
				applyPlain(t, plain.Shadow, op)
				if len(ops)%10 != 0 {
					continue
				}
				ok(t, os.RemoveAll(view.Shadow))
				ok(t, os.Mkdir(view.Shadow, 0o755))
				x.materialize(view.Shadow)
				got, err := view.Tree(true)
				ok(t, err)
				want, err := plain.Tree(true)
				ok(t, err)
				if got != want {
					t.Fatalf("after %v the view has tree %s, the plain directory %s", ops, got, want)
				}
			}
		})
	}
}
