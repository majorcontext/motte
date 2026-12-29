package main

import (
	"debug/elf"
	"encoding/binary"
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

// TestEveryImageOfAReleaseBuildIsPinned: a tag of another registry account can move between two builds of one commit.
func TestEveryImageOfAReleaseBuildIsPinned(t *testing.T) {
	t.Parallel()
	var out strings.Builder
	if err := imageCmd([]string{"-name", "motte", "-repo", "r/motte", "-version", "v1.2.3", "-push", "-dry-run"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "generator="+sbomImage) || !strings.Contains(sbomImage, "@sha256:") {
		t.Errorf("the push does not pin the image that writes the SBOM:\n%s", out.String())
	}
	files, err := filepath.Glob("../../../../images/*/Dockerfile")
	if err != nil || len(files) == 0 {
		t.Fatalf("Dockerfiles: %v %v", files, err)
	}
	for _, f := range append(files, "../../../../.github/workflows/image.yml") {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, u := range []struct{ action, image string }{{"docker/setup-qemu-action@", " image: tonistiigi/binfmt:"}, {"docker/setup-buildx-action@", "image=moby/buildkit:"}} {
			if uses, pins := strings.Count(string(data), u.action), strings.Count(string(data), u.image); uses != pins {
				t.Errorf("%s: %d uses of %s and %d images for them", f, uses, u.action, pins)
			}
		}
		for line := range strings.Lines(string(data)) {
			image := strings.HasPrefix(line, "FROM ") || strings.HasPrefix(line, "# syntax=") || strings.Contains(line, " image: ") || strings.Contains(line, "image=")
			if image && !strings.Contains(line, "@sha256:") {
				t.Errorf("%s: not pinned by digest: %s", f, line)
			}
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
	for _, want := range []string{"-e RUSTFLAGS=-C target-feature=+crt-static ", "--target x86_64-unknown-linux-gnu", "alpine:3.22@sha256:"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("command lacks %q:\n%s", want, out.String())
		}
	}
}

// TestCheckStaticPIE: a plain static executable loads at a fixed address; a dynamic one needs the libc of the host.
func TestCheckStaticPIE(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		typ   elf.Type
		progs []elf.ProgType
		ok    bool
	}{{elf.ET_DYN, []elf.ProgType{elf.PT_LOAD, elf.PT_DYNAMIC}, true}, {elf.ET_EXEC, []elf.ProgType{elf.PT_LOAD}, false},
		{elf.ET_DYN, []elf.ProgType{elf.PT_INTERP, elf.PT_LOAD}, false}} {
		hdr := make([]byte, 64+56*len(c.progs))
		copy(hdr, "\x7fELF\x02\x01\x01")
		binary.LittleEndian.PutUint16(hdr[16:], uint16(c.typ))
		binary.LittleEndian.PutUint16(hdr[18:], uint16(elf.EM_X86_64))
		binary.LittleEndian.PutUint32(hdr[20:], 1)
		binary.LittleEndian.PutUint64(hdr[32:], 64)
		binary.LittleEndian.PutUint16(hdr[52:], 64)
		binary.LittleEndian.PutUint16(hdr[54:], 56)
		binary.LittleEndian.PutUint16(hdr[56:], uint16(len(c.progs)))
		for i, p := range c.progs {
			binary.LittleEndian.PutUint32(hdr[64+56*i:], uint32(p))
		}
		path := filepath.Join(t.TempDir(), "jj")
		if err := os.WriteFile(path, hdr, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := checkStaticPIE(path); (err == nil) != c.ok {
			t.Errorf("%v %v: err = %v, want ok %v", c.typ, c.progs, err, c.ok)
		}
	}
}
