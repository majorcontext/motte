//go:build linux

package fuseoverlay

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// mountEntry is one line of a mountinfo file.
type mountEntry struct {
	// ID and Dev are the numbers of the mount and of its file system, which the kernel gives again after an unmount.
	ID, Dev string
	// Root is the directory of the file system that the mount shows; a bind of a subdirectory has another one than "/".
	Root       string
	Mountpoint string
	FSType     string
	// Opts are the super options. A key without a value has the value "".
	Opts map[string]string
	// PID and NS name the process and the mount namespace that the entry was read from; they are zero for the plugin.
	PID int
	NS  string
}

func (m mountEntry) upperdir() string { return m.Opts["upperdir"] }

// parseMountinfo parses the text of a mountinfo file. A line that does not parse is an error.
func parseMountinfo(text string) ([]mountEntry, error) {
	var out []mountEntry
	sc := bufio.NewScanner(strings.NewReader(text))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		sep := 6
		for sep < len(f) && f[sep] != "-" {
			sep++
		}
		if sep+2 >= len(f) {
			return nil, fmt.Errorf("mountinfo: malformed line %q", sc.Text())
		}
		e := mountEntry{ID: f[0], Dev: f[2], Root: unescapeMount(f[3]), Mountpoint: unescapeMount(f[4]), FSType: f[sep+1], Opts: map[string]string{}}
		if sep+3 < len(f) {
			for _, o := range strings.Split(f[sep+3], ",") {
				k, v, _ := strings.Cut(o, "=")
				e.Opts[k] = unescapeMount(v)
			}
		}
		out = append(out, e)
	}
	return out, sc.Err()
}

// forContainer reports whether the kubelet mounted dir as a part of a volume for one container. Only the place below the
// directory of the pod tells it, because a volume can have any name, also volume-subpaths.
func forContainer(dir string) bool {
	f := strings.Split(dir, "/")
	n := len(f)
	return n > 6 && f[n-6] == "pods" && f[n-4] == "volume-subpaths"
}

// PodMounts lists the volumes that a plugin with the state directory state mounted, each as its mount points in the
// namespace of this process: the overlay of a workspace volume and the FUSE mount of a repos volume. A volume has one file
// system, so a bind of it is another mount point of the same volume, and a bind for a container is no publication and does
// not show. The control socket of a pod is not among them, because only a pod with a workspace volume has one. The mounts
// below state are parts of a workspace volume. proc is the procfs, and reposType is the type of a repos mount.
func PodMounts(proc, state, reposType string) ([][]string, error) {
	text, err := os.ReadFile(filepath.Join(proc, "self", "mountinfo"))
	if err != nil {
		return nil, err
	}
	es, err := parseMountinfo(string(text))
	if err != nil {
		return nil, err
	}
	vols := filepath.Join(state, "vol") + "/"
	var out [][]string
	at := map[string]int{}
	for _, e := range es {
		if e.FSType != reposType && (e.FSType != "overlay" || !strings.HasPrefix(e.upperdir(), vols)) || forContainer(e.Mountpoint) {
			continue
		}
		i, ok := at[e.Dev]
		if !ok {
			i = len(out)
			at[e.Dev], out = i, append(out, nil)
		}
		out[i] = append(out[i], e.Mountpoint)
	}
	return out, nil
}

// Holders notes the file system of the mount at target and returns a scan for the mounts of it in the other mount
// namespaces, each as its path, one process of the namespace and the namespace. The unmount of target comes between the
// two. The answer is for a log and not for a decision: it finds no process that has only an open file, the kernel can give
// the device number to a new file system of the same type, and with an error the list can miss a mount.
func Holders(proc, target string) func() ([]string, error) {
	var held mountEntry
	text, err := os.ReadFile(filepath.Join(proc, "self", "mountinfo"))
	if err == nil {
		var es []mountEntry
		es, err = parseMountinfo(string(text))
		for _, e := range es {
			if e.Mountpoint == target {
				held = e
			}
		}
	}
	return func() ([]string, error) {
		if err != nil || held.Dev == "" {
			return nil, err
		}
		all, err := readMounts(proc, realProc)
		var out []string
		for _, e := range all {
			if e.PID != 0 && e.Dev == held.Dev && e.FSType == held.FSType {
				out = append(out, fmt.Sprintf("%s (pid %d, mount namespace %s)", e.Mountpoint, e.PID, e.NS))
			}
		}
		return out, err
	}
}

// unescapeMount decodes the octal escapes (\040 for a space) of a mountinfo field.
func unescapeMount(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+4 <= len(s) {
			if n, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(n))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// hostMounts reads the mountinfo of the plugin and of one live process for each other mount namespace in the
// procfs at proc. A process that exits before the read is replaced by the next process of its namespace; a namespace
// whose processes all exited is empty. Any other failure to name a namespace or to read or parse its mountinfo fails
// the scan, because the namespace could hold the overlay. The scan sees other pods only when the plugin shares the
// PID namespace of the host.
func hostMounts(proc string) ([]mountEntry, error) { return scanMounts(proc, realProc) }

// procReader reads the files and the links of a procfs.
type procReader struct {
	file func(string) ([]byte, error)
	link func(string) (string, error)
}

var realProc = procReader{os.ReadFile, os.Readlink}

func scanMounts(proc string, read procReader) ([]mountEntry, error) {
	out, err := readMounts(proc, read)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// readMounts is scanMounts that goes on after a namespace that it cannot read, and returns the rest with the errors.
func readMounts(proc string, read procReader) ([]mountEntry, error) {
	selfNS, _ := os.Readlink(filepath.Join(proc, "self", "ns", "mnt"))
	text, err := os.ReadFile(filepath.Join(proc, "self", "mountinfo"))
	if err != nil {
		return nil, err
	}
	out, err := parseMountinfo(string(text))
	if err != nil {
		return nil, err
	}
	var order []string
	var missed []error
	pidsOf := map[string][]string{}
	dirs, _ := filepath.Glob(filepath.Join(proc, "[0-9]*"))
	for _, dir := range dirs {
		ns, err := read.namespace(dir)
		if gone(err) {
			continue
		}
		if err != nil {
			missed = append(missed, err)
			continue
		}
		if ns == selfNS {
			continue
		}
		if _, ok := pidsOf[ns]; !ok {
			order = append(order, ns)
		}
		pidsOf[ns] = append(pidsOf[ns], dir)
	}
	for _, ns := range order {
		es, err := readNamespace(ns, pidsOf[ns], read)
		if err != nil {
			missed = append(missed, fmt.Errorf("mount namespace %s: %w", ns, err))
		}
		out = append(out, es...)
	}
	return out, errors.Join(missed...)
}

// readNamespace reads the mountinfo of the first of dirs that still exists. The kernel answers EINVAL to a read of
// the mountinfo of a process that is exiting, whose mount namespace is already released; that counts as gone only when
// the namespace link of the process is gone too, so an unreadable file of a live process still fails the scan.
func readNamespace(ns string, dirs []string, read procReader) ([]mountEntry, error) {
	for _, dir := range dirs {
		text, err := read.file(filepath.Join(dir, "mountinfo"))
		if gone(err) || errors.Is(err, syscall.EINVAL) && read.exited(dir) {
			continue
		}
		if err != nil {
			return nil, err
		}
		es, err := parseMountinfo(string(text))
		if err != nil {
			return nil, err
		}
		pid, _ := strconv.Atoi(filepath.Base(dir))
		for i := range es {
			es[i].PID, es[i].NS = pid, ns
		}
		return es, nil
	}
	return nil, nil
}

func (r procReader) exited(dir string) bool {
	_, err := r.namespace(dir)
	return gone(err)
}

// namespace names the mount namespace of a process. The kernel answers EACCES also for a process that ended after the lookup
// of the link, and a new lookup then finds no process. So only a process that is still there after another try denies the read.
func (r procReader) namespace(dir string) (ns string, err error) {
	for range 3 {
		if ns, err = r.link(filepath.Join(dir, "ns", "mnt")); !errors.Is(err, syscall.EACCES) {
			break
		}
	}
	return ns, err
}

// gone reports whether err means that the process exited.
func gone(err error) bool { return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) }
