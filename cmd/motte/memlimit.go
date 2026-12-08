package main

import (
	"path"
	"slices"
	"strconv"
	"strings"
)

// The memory bound of the service counts live bytes, and the default GC lets the heap grow to twice the live bytes, so
// without a soft limit under the cgroup limit the kernel kills a process whose live bytes are inside the bound.
func goMemoryLimit(getenv func(string) string, read func(string) ([]byte, error)) int64 {
	if getenv("GOMEMLIMIT") != "" {
		return 0
	}
	cg, err := read("/proc/self/cgroup")
	if err != nil {
		return 0
	}
	mi, err := read("/proc/self/mountinfo")
	if err != nil {
		return 0
	}
	roots := map[string]string{}
	for _, line := range strings.Split(string(mi), "\n") {
		if f := strings.Fields(line); len(f) > 4 {
			roots[unescapeMountField(f[4])] = unescapeMountField(f[3])
		}
	}
	var limit int64
	for _, line := range strings.Split(string(cg), "\n") {
		f := strings.SplitN(line, ":", 3)
		if len(f) != 3 {
			continue
		}
		mount, file := "/sys/fs/cgroup", "memory.max"
		if f[1] != "" {
			if !slices.Contains(strings.Split(f[1], ","), "memory") {
				continue
			}
			mount, file = "/sys/fs/cgroup/memory", "memory.limit_in_bytes"
		}
		root, ok := roots[mount]
		if !ok {
			continue
		}
		dir, ok := belowRoot(path.Clean("/"+f[2]), root)
		if !ok {
			continue
		}
		for ; ; dir = path.Dir(dir) {
			if n := cgroupLimit(read, path.Join(mount, dir, file)); n > 0 && (limit == 0 || n < limit) {
				limit = n
			}
			if dir == "/" {
				break
			}
		}
	}
	return limit / 10 * 9
}

func unescapeMountField(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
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

func belowRoot(p, root string) (string, bool) {
	if root == "/" {
		return p, true
	}
	if p == root {
		return "/", true
	}
	rest, ok := strings.CutPrefix(p, root+"/")
	return "/" + rest, ok
}

func cgroupLimit(read func(string) ([]byte, error), file string) int64 {
	b, err := read(file)
	if err != nil {
		return 0
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	if err != nil || n >= 1<<62 {
		return 0
	}
	return n
}
