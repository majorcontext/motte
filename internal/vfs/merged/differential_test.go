package merged_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/upperdir"
	"github.com/majorcontext/motte/internal/vfs/upperdir/simkit"
)

func simLeaves() map[string]string {
	leaves := map[string]string{}
	for _, l := range simkit.BaseLeaves {
		p := strings.TrimRight(l, "*@")
		leaves[l] = "base:" + p
		if strings.HasSuffix(l, "@") {
			leaves[l] = "target:" + p
		}
	}
	return leaves
}

// apply replays one operation of the script on the merged file system.
func (x *fx) apply(op string) {
	x.t.Helper()
	ctx := x.t.Context()
	f := strings.Fields(op)
	d, name := x.parent(f[1])
	switch f[0] {
	case "write":
		e, err := x.try(f[1])
		if err != nil {
			x.create(f[1], "w")
			return
		}
		x.size(e.Handle, 0)
		x.write(e.Handle, 0, "w")
	case "chmod":
		e := x.walk(f[1])
		mode := e.Mode ^ 0o100
		_, err := x.fs.SetAttr(ctx, e.Handle, merged.SetAttr{Mode: &mode})
		ok(x.t, err)
	case "rm":
		if e := x.walk(f[1]); e.Kind == merged.KindDir {
			ok(x.t, x.fs.Rmdir(ctx, d, name))
		} else {
			ok(x.t, x.fs.Unlink(ctx, d, name))
		}
	case "mkdir":
		_, err := x.fs.Mkdir(ctx, d, name, 0o755)
		ok(x.t, err)
	case "mvfile", "mvdir":
		nd, nn := x.parent(f[2])
		ok(x.t, x.fs.Rename(ctx, d, name, nd, nn))
	}
}

// A rule of the dirty set that merged.FS applies differently from the overlay fails the test and names the
// operation.
func TestDirtyOfTheUpperMatchesTheOverlay(t *testing.T) {
	t.Parallel()
	for seed := uint64(0); seed < 200; seed++ {
		s := simkit.New(seed)
		x := newFx(t, simLeaves())
		var ops []string
		for range 30 {
			op := s.Step()
			if op == "" {
				continue
			}
			ops = append(ops, op)
			x.apply(op)
			if got, want := x.dirtyFmt(true), renderScan(t, s); got != want {
				t.Fatalf("seed %d after %v\n merged  %s\n overlay %s", seed, ops, got, want)
			}
			if err := s.Check(); err != nil {
				t.Fatalf("seed %d after %v: model: %v", seed, ops, err)
			}
		}
	}
}

func renderScan(t *testing.T, s *simkit.Sim) string {
	t.Helper()
	es, err := upperdir.Scan(context.Background(), s.Up, "", s.Lower, nil)
	ok(t, err)
	var out []string
	for _, e := range es {
		str := fmt.Sprintf("%s:%s", e.Path, e.Kind)
		if e.Opaque {
			str += ":opaque"
		}
		if e.Exec {
			str += ":exec"
		}
		out = append(out, str)
	}
	return strings.Join(out, " ")
}
