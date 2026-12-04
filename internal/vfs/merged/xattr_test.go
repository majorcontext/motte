package merged_test

import (
	"errors"
	"slices"
	"syscall"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func TestXattrListAndRemoveAreDurable(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "A"})
	a := x.walk("a").Handle
	if names, err := x.fs.ListXattr(t.Context(), a); err != nil || len(names) != 0 {
		t.Fatalf("a base file lists %v, %v", names, err)
	}
	tok := x.token()
	if err := x.fs.RemoveXattr(t.Context(), a, "user.none"); !errors.Is(err, syscall.ENODATA) {
		t.Fatalf("remove of a missing attribute answered %v, want ENODATA", err)
	}
	if x.token() != tok || x.dirty() != "" {
		t.Fatal("a refused remove changed the file or promoted it")
	}
	ok(t, x.fs.SetXattr(t.Context(), a, "user.empty", nil))
	ok(t, x.fs.SetXattr(t.Context(), a, "user.k", []byte("v")))
	ok(t, x.fs.SetXattr(t.Context(), a, "user.gone", []byte("g")))
	ok(t, x.fs.RemoveXattr(t.Context(), a, "user.gone"))
	check := func(when string) {
		t.Helper()
		h := x.walk("a").Handle
		names, err := x.fs.ListXattr(t.Context(), h)
		ok(t, err)
		if slices.Sort(names); !slices.Equal(names, []string{"user.empty", "user.k"}) {
			t.Fatalf("%s: the attributes are %v", when, names)
		}
		if v, err := x.fs.GetXattr(t.Context(), h, "user.empty"); err != nil || len(v) != 0 {
			t.Fatalf("%s: an empty value reads %q, %v; set-empty is not remove", when, v, err)
		}
		if _, err := x.fs.GetXattr(t.Context(), h, "user.gone"); !errors.Is(err, syscall.ENODATA) {
			t.Fatalf("%s: a removed attribute reads %v, want ENODATA", when, err)
		}
	}
	check("live")
	for _, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed} {
		ok(t, x.fs.Sync(t.Context()))
		x.crash(mode, 1)
		check("after a restart")
		ok(t, x.fs.Checkpoint())
		x.crash(mode, 1)
		check("after a checkpoint")
	}
}
