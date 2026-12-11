package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestImageTags(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		in   string
		want []string
		err  bool
	}{
		{"v1.2.3", []string{"1.2.3", "1.2"}, false},
		{"0.4.0", []string{"0.4.0", "0.4"}, false},
		{"v1.2.3-rc.1", []string{"1.2.3-rc.1"}, false},
		{"main", nil, true},
	} {
		got, err := imageTags(c.in)
		if (err != nil) != c.err || !reflect.DeepEqual(got, c.want) {
			t.Errorf("imageTags(%q) = %v, %v; want %v, err %v", c.in, got, err, c.want, c.err)
		}
	}
}

// TestJJBuildGetsTheTagAndStripsTheBinary: a released jj that prints no version cannot be told apart in a box, and one
// that keeps the debug info of the crate profile is ten times larger in every image that ships it.
func TestJJBuildGetsTheTagAndStripsTheBinary(t *testing.T) {
	t.Parallel()
	var out strings.Builder
	if err := jjCmd([]string{"-out", "x", "-arch", "amd64", "-version", "v1.2.3", "-dry-run"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "-e MOTTE_VERSION=v1.2.3 ") {
		t.Errorf("build command lacks the version:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "-e CARGO_PROFILE_RELEASE_STRIP=symbols ") {
		t.Errorf("build command does not strip the binary:\n%s", out.String())
	}
}

// TestAReleaseAlwaysHoldsTheClientWithTheFullBinary: a thin client without the full binary beside it cannot run any
// command, so one release writes both files with their sums, and the switch writes the full binary alone as jj.
func TestAReleaseAlwaysHoldsTheClientWithTheFullBinary(t *testing.T) {
	t.Parallel()
	target := t.TempDir()
	for name, body := range map[string]string{"jj": "thin", "jj-full": "full"} {
		if err := os.WriteFile(filepath.Join(target, name), []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	both, only := t.TempDir(), t.TempDir()
	if err := writeArtifacts(target, both, "arm64", true); err != nil {
		t.Fatal(err)
	}
	if err := writeArtifacts(target, only, "arm64", false); err != nil {
		t.Fatal(err)
	}
	names := func(dir string) []string {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, e := range entries {
			got = append(got, e.Name())
		}
		return got
	}
	want := []string{"jj-full-linux-arm64", "jj-full-linux-arm64.sha256", "jj-linux-arm64", "jj-linux-arm64.sha256"}
	if got := names(both); !reflect.DeepEqual(got, want) {
		t.Errorf("a release holds %v; want %v", got, want)
	}
	if got := names(only); !reflect.DeepEqual(got, want[2:]) {
		t.Errorf("the full-only release holds %v; want %v", got, want[2:])
	}
	if err := writeArtifacts(target, both, "arm64", false); err != nil {
		t.Fatal(err)
	}
	if got := names(both); !reflect.DeepEqual(got, want[2:]) {
		t.Errorf("a full-only release over a thin one holds %v; want %v", got, want[2:])
	}
	if body, _ := os.ReadFile(filepath.Join(only, "jj-linux-arm64")); string(body) != "full" {
		t.Errorf("the full-only release ships %q as jj", body)
	}
}
