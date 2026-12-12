package main

import (
	"crypto/sha256"
	"debug/elf"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

// The binary is a static position-independent executable of the glibc of its build system: it needs no libc on the host,
// and the kernel still places it at a random address. The files and dns name services are linked in; any other name
// service of a host is a libnss module that a static glibc loads from the host, and a host without a matching glibc fails it.
const (
	buildImage = "rust:1.99.1-bookworm@sha256:e9da6f6c3ed5095fd5d33bf7cdf309830a178a8147888f1b2f76d5769bd9306c"
	smokeImage = "debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc"
	bareImage  = "alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f"
)

var jjTargets = map[string]string{"amd64": "x86_64-unknown-linux-gnu", "arm64": "aarch64-unknown-linux-gnu"}

func jjCmd(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("jj", flag.ContinueOnError)
	outDir := fs.String("out", "", "directory for jj-linux-ARCH and jj-linux-ARCH.sha256")
	arch := fs.String("arch", runtime.GOARCH, "amd64 or arm64")
	src := fs.String("src", "jj", "the jj crate directory")
	version := fs.String("version", "", "the version that jj version prints, such as the release tag")
	dry := fs.Bool("dry-run", false, "print the commands and run none")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *outDir == "" {
		return errors.New("jj needs -out")
	}
	if *arch != "amd64" && *arch != "arm64" {
		return fmt.Errorf("arch %q is not amd64 or arm64", *arch)
	}
	crate, err := filepath.Abs(*src)
	if err != nil {
		return err
	}
	r := runner{dryRun: *dry, out: out}
	plat := "linux/" + *arch
	// The crate keeps debug info in its release profile for local profiling; the released binary drops it, which
	// cuts it from about 370 MB to about 40 MB in every image that ships it.
	build := []string{"run", "--rm", "--platform", plat, "-v", crate + ":/w", "-w", "/w",
		"-e", "CARGO_PROFILE_RELEASE_DEBUG=0", "-e", "CARGO_PROFILE_RELEASE_STRIP=symbols",
		"-e", "RUSTFLAGS=-C target-feature=+crt-static"}
	if *version != "" {
		build = append(build, "-e", "MOTTE_VERSION="+*version)
	}
	build = append(build, buildImage, "cargo", "build", "--release", "--locked", "--bin", "jj", "--target", jjTargets[*arch])
	if err := r.run("", "docker", build...); err != nil {
		return err
	}
	bin := filepath.Join(crate, "target", jjTargets[*arch], "release", "jj")
	if !*dry {
		if err := checkStaticPIE(bin); err != nil {
			return err
		}
		fmt.Fprintln(out, "checked", bin, "is ET_DYN with no interpreter and no shared library")
	}
	mount := filepath.Dir(bin) + ":/b:ro"
	if err := r.run("", "docker", "run", "--rm", "--platform", plat, "-v", mount, smokeImage, "/b/jj", "version"); err != nil {
		return err
	}
	if err := r.run("", "docker", "run", "--rm", "--platform", plat, "--user", "4242:4242", "-v", mount, bareImage, "sh", "-ec",
		"cd /tmp && /b/jj version && /b/jj git init r && cd r && /b/jj log --no-pager"); err != nil {
		return err
	}
	if *dry {
		return nil
	}
	return writeArtifact(bin, *outDir, "jj-linux-"+*arch)
}

// checkStaticPIE fails unless the binary is a position-independent executable that asks for no interpreter and no shared
// library: a plain static executable would load at a fixed address, a dynamic one would need the libc of the host.
func checkStaticPIE(path string) error {
	f, err := elf.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if f.Type != elf.ET_DYN {
		return fmt.Errorf("%s is %v, not ET_DYN: it would load at a fixed address", path, f.Type)
	}
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP {
			return fmt.Errorf("%s has an interpreter: it is not static", path)
		}
	}
	libs, err := f.ImportedLibraries()
	if err != nil {
		return err
	}
	if len(libs) > 0 {
		return fmt.Errorf("%s needs the shared libraries %v", path, libs)
	}
	return nil
}

func writeArtifact(bin, dir, name string) error {
	data, err := os.ReadFile(bin)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o755); err != nil {
		return err
	}
	sum := fmt.Sprintf("%x  %s\n", sha256.Sum256(data), name)
	return os.WriteFile(filepath.Join(dir, name+".sha256"), []byte(sum), 0o644)
}
