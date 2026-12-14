package nfs

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"golang.org/x/text/unicode/norm"
)

// mountOptions are the options of mount(8) after the port. hard keeps a caller blocked, with its descriptors and its
// acknowledged writes, while the daemon restarts. locallocks keeps byte-range locks in the client, because the
// server has no lock manager. sync makes a write(2) wait for the server, so a write that returned is never in the
// client alone. rsize and wsize are the sizes that measured fastest.
const mountOptions = "vers=3,tcp,hard,locallocks,noresvport,timeo=10,rsize=32768,wsize=32768,sync"

func mountNFS(ctx context.Context, port int, target string) error {
	opts := fmt.Sprintf("port=%d,mountport=%d,%s", port, port, mountOptions)
	if out, err := exec.CommandContext(ctx, "/sbin/mount", "-t", "nfs", "-o", opts, "127.0.0.1:/", target).CombinedOutput(); err != nil {
		return fmt.Errorf("mount: %w: %s", err, out)
	}
	return nil
}

func unmountNFS(ctx context.Context, target string, force bool) error {
	args := []string{target}
	if force {
		args = []string{"-f", target}
	}
	if out, err := exec.CommandContext(ctx, "/sbin/umount", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("umount: %w: %s", err, out)
	}
	return nil
}

type mountInfo struct{ fstype, from string }

const mountSource = "127.0.0.1:/"

// resolveTarget makes the path that the mount table names. It takes the parent from the kernel, which resolves its
// links and its case, and then follows links of the target itself, but only while the table does not list the target:
// a stat of a mount whose daemon is down blocks for good, and a mount point is no link.
func resolveTarget(target string) (string, error) {
	p := filepath.Clean(target)
	for range 32 {
		dir, fold, err := canonDir(filepath.Dir(p))
		if err != nil {
			return "", err
		}
		p = filepath.Join(dir, filepath.Base(p))
		table, err := mountTable()
		if err != nil {
			return "", err
		}
		if mp, ok := listed(table, p, fold); ok {
			return mp, nil
		}
		link, err := os.Readlink(p)
		if err != nil {
			if c, _, cerr := canonDir(p); cerr == nil {
				p = c
			}
			return p, nil
		}
		if !filepath.IsAbs(link) {
			link = filepath.Join(filepath.Dir(p), link)
		}
		p = link
	}
	return "", fmt.Errorf("%s: too many levels of symbolic links", target)
}

// listed finds p in the mount table. A volume that ignores case lists the name as it was created, and a name of
// another case or normalization form reaches the same directory.
func listed(table map[string]mountInfo, p string, fold bool) (string, bool) {
	if _, ok := table[p]; ok {
		return p, true
	}
	if !fold {
		return "", false
	}
	dir, name := filepath.Split(p)
	name = norm.NFD.String(name)
	for k := range table {
		if kdir, kname := filepath.Split(k); kdir == dir && strings.EqualFold(norm.NFD.String(kname), name) {
			return k, true
		}
	}
	return "", false
}

// mountedAt reports whether target is an NFS mount of this export: file system type nfs, source 127.0.0.1:/ and the
// stored port. foreign says that another mount holds target, and any mount is foreign while no port is stored.
func mountedAt(ctx context.Context, target string, port int) (up, foreign bool, err error) {
	table, err := mountTable()
	if err != nil {
		return false, false, err
	}
	mi, ok := table[target]
	if !ok {
		return false, false, nil
	}
	if mi.fstype != "nfs" || mi.from != mountSource {
		return false, true, nil
	}
	if port == 0 {
		return false, true, nil
	}
	got, err := mountPort(ctx, target)
	if err != nil {
		return false, false, err
	}
	return got == 0 || got == port, got != 0 && got != port, nil
}

var portOption = regexp.MustCompile(`\bport=(\d+)`)

// mountPort reads the port of the mount at target from nfsstat(1), because getfsstat does not carry it.
func mountPort(ctx context.Context, target string) (int, error) {
	out, err := exec.CommandContext(ctx, "/usr/bin/nfsstat", "-m").Output()
	if err != nil {
		return 0, fmt.Errorf("nfsstat: %w", err)
	}
	inTarget := false
	for _, line := range strings.Split(string(out), "\n") {
		switch {
		case strings.HasPrefix(line, target+" from "):
			inTarget = true
		case inTarget && strings.Contains(line, "NFS parameters:"):
			if m := portOption.FindStringSubmatch(line); m != nil {
				return strconv.Atoi(m[1])
			}
			return 0, nil
		case inTarget && line != "" && line[0] != ' ':
			return 0, nil
		}
	}
	return 0, nil
}
