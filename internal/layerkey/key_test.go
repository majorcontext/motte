package layerkey

import (
	"errors"
	"slices"
	"testing"
)

const (
	shaA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	shaB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func base() Inputs {
	return Inputs{
		Platform: "linux/amd64/glibc",
		Mount:    "/work/app",
		Roots:    []string{"node_modules", "packages/a/node_modules"},
		Tools:    []Tool{{"node", "22.1.0"}, {"pnpm", "9.1.0"}},
		Files:    []File{{"pnpm-lock.yaml", shaA}, {".npmrc", shaB}},
	}
}

func key(t *testing.T, in Inputs) string {
	t.Helper()
	k, err := in.Key()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestKeyIsStable(t *testing.T) {
	t.Parallel()
	const want = "599b58387a444c530cd1c6210bbcc9ef303a614bc8701dca760855890cf0b849"
	if got := key(t, base()); got != want {
		t.Errorf("key = %s, want the pinned %s: a change of the encoding invalidates every stored layer", got, want)
	}
}

func TestKeyIgnoresOrderAndKeepsInputs(t *testing.T) {
	t.Parallel()
	in := base()
	flipped := base()
	slices.Reverse(flipped.Roots)
	slices.Reverse(flipped.Tools)
	slices.Reverse(flipped.Files)
	if key(t, in) != key(t, flipped) {
		t.Error("a reordered list changed the key")
	}
	if flipped.Files[0].Path != ".npmrc" || flipped.Tools[0].Name != "pnpm" || flipped.Roots[0] != "packages/a/node_modules" {
		t.Errorf("Key reordered the caller's lists: %+v", flipped)
	}
}

func TestEveryInputChangesTheKey(t *testing.T) {
	t.Parallel()
	seen := map[string]string{key(t, base()): "base"}
	for name, edit := range map[string]func(*Inputs){
		"platform":       func(in *Inputs) { in.Platform = "linux/arm64/glibc" },
		"mount":          func(in *Inputs) { in.Mount = "/work/app2" },
		"root added":     func(in *Inputs) { in.Roots = append(in.Roots, "packages/b/node_modules") },
		"root renamed":   func(in *Inputs) { in.Roots[1] = "packages/c/node_modules" },
		"tool version":   func(in *Inputs) { in.Tools[0].Version = "22.1.1" },
		"tool name":      func(in *Inputs) { in.Tools[1].Name = "npm" },
		"tool added":     func(in *Inputs) { in.Tools = append(in.Tools, Tool{"python", "3.12"}) },
		"file content":   func(in *Inputs) { in.Files[0].SHA = shaB },
		"file path":      func(in *Inputs) { in.Files[1].Path = "other/.npmrc" },
		"file added":     func(in *Inputs) { in.Files = append(in.Files, File{"patches/x.patch", shaA}) },
		"file removed":   func(in *Inputs) { in.Files = in.Files[:1] },
		"tool boundary":  func(in *Inputs) { in.Tools = []Tool{{"node", "22.1.0pnpm"}, {"9.1.0", "x"}} },
		"root boundary":  func(in *Inputs) { in.Roots = []string{"node_modules/packages", "a/node_modules"} },
		"fields shifted": func(in *Inputs) { in.Platform, in.Mount = "linux/amd64/glibc/work", "/app" },
	} {
		in := base()
		edit(&in)
		k := key(t, in)
		if prev, dup := seen[k]; dup {
			t.Errorf("%s gives the key of %s", name, prev)
		}
		seen[k] = name
	}
}

func TestInvalidInputsHaveNoKey(t *testing.T) {
	t.Parallel()
	for name, edit := range map[string]func(*Inputs){
		"no platform":    func(in *Inputs) { in.Platform = "" },
		"relative mount": func(in *Inputs) { in.Mount = "work/app" },
		"unclean mount":  func(in *Inputs) { in.Mount = "/work/../app" },
		"root mount":     func(in *Inputs) { in.Mount = "/" },
		"control root":   func(in *Inputs) { in.Roots = []string{"pkg/.Git"} },
		"below control":  func(in *Inputs) { in.Roots = []string{".jj/data"} },
		"no roots":       func(in *Inputs) { in.Roots = nil },
		"absolute root":  func(in *Inputs) { in.Roots[0] = "/node_modules" },
		"parent root":    func(in *Inputs) { in.Roots[0] = "../x" },
		"dot root":       func(in *Inputs) { in.Roots[0] = "." },
		"trailing slash": func(in *Inputs) { in.Roots[0] = "node_modules/" },
		"backslash root": func(in *Inputs) { in.Roots[0] = `a\b` },
		"separated nest": func(in *Inputs) { in.Roots = []string{"a", "a-b", "a/c"} },
		"nested roots":   func(in *Inputs) { in.Roots[1] = "node_modules/x" },
		"repeated root":  func(in *Inputs) { in.Roots[1] = "node_modules" },
		"empty tool":     func(in *Inputs) { in.Tools[0].Version = "" },
		"repeated tool":  func(in *Inputs) { in.Tools[1].Name = "node" },
		"no files":       func(in *Inputs) { in.Files = nil },
		"short sha":      func(in *Inputs) { in.Files[0].SHA = "abc" },
		"uppercase sha":  func(in *Inputs) { in.Files[0].SHA = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" },
		"repeated file":  func(in *Inputs) { in.Files[1].Path = "pnpm-lock.yaml" },
		"unclean file":   func(in *Inputs) { in.Files[0].Path = "a//b" },
	} {
		in := base()
		edit(&in)
		if k, err := in.Key(); !errors.Is(err, ErrInvalid) || k != "" {
			t.Errorf("%s: key %q, error %v, want ErrInvalid", name, k, err)
		}
	}
}

func TestBaseKeyIgnoresFilesAndOrderAndFollowsTheRest(t *testing.T) {
	t.Parallel()
	baseKey := func(in Inputs) string {
		k, err := in.BaseKey()
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	want := baseKey(base())
	other := base()
	other.Files = []File{{"yarn.lock", shaB}}
	slices.Reverse(other.Tools)
	if baseKey(other) != want {
		t.Error("the input files or the order changed the base key")
	}
	if want == key(t, base()) {
		t.Error("the base key equals the key")
	}
	for name, edit := range map[string]func(*Inputs){
		"platform": func(in *Inputs) { in.Platform = "linux/arm64/glibc" },
		"mount":    func(in *Inputs) { in.Mount = "/other" },
		"root":     func(in *Inputs) { in.Roots = in.Roots[:1] },
		"tool":     func(in *Inputs) { in.Tools[0].Version = "9" },
	} {
		in := base()
		edit(&in)
		if baseKey(in) == want {
			t.Errorf("%s did not change the base key", name)
		}
	}
	if _, err := (Inputs{Platform: "p", Mount: "relative", Roots: []string{"a"}}).BaseKey(); !errors.Is(err, ErrInvalid) {
		t.Errorf("an invalid mount: %v", err)
	}
}
