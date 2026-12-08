package main

import (
	"errors"
	"testing"
)

func TestGoMemoryLimitIsNineTenthsOfTheTightestCgroupLimit(t *testing.T) {
	t.Parallel()
	const v2, v1 = "30 23 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n", "31 23 0:27 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n"
	const v1Subtree = "31 23 0:27 /p/c /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n"
	for _, c := range []struct {
		env   string
		files map[string]string
		want  int64
	}{
		{"", map[string]string{"/proc/self/mountinfo": v2, "/proc/self/cgroup": "0::/\n", "/sys/fs/cgroup/memory.max": "2000\n"}, 1800},
		{"", map[string]string{"/proc/self/mountinfo": v1, "/proc/self/cgroup": "4:memory:/\n", "/sys/fs/cgroup/memory/memory.limit_in_bytes": "1000"}, 900},
		{"", map[string]string{"/proc/self/mountinfo": v2, "/proc/self/cgroup": "0::/\n", "/sys/fs/cgroup/memory.max": "max\n"}, 0},
		{"", map[string]string{"/proc/self/mountinfo": v1, "/proc/self/cgroup": "5:cpu,memory:/\n", "/sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712"}, 0},
		{"", map[string]string{"/proc/self/mountinfo": v2, "/proc/self/cgroup": "0::/a/b\n", "/sys/fs/cgroup/memory.max": "max", "/sys/fs/cgroup/a/memory.max": "3000", "/sys/fs/cgroup/a/b/memory.max": "max"}, 2700},
		{"", map[string]string{"/proc/self/mountinfo": v2, "/proc/self/cgroup": "0::/a/b\n", "/sys/fs/cgroup/a/memory.max": "3000", "/sys/fs/cgroup/a/b/memory.max": "2000"}, 1800},
		{"", map[string]string{"/proc/self/mountinfo": v1Subtree, "/proc/self/cgroup": "5:memory:/p/c/d\n", "/sys/fs/cgroup/memory/memory.limit_in_bytes": "3000", "/sys/fs/cgroup/memory/d/memory.limit_in_bytes": "2000"}, 1800},
		{"", map[string]string{"/proc/self/mountinfo": `31 23 0:27 /p/a\040b /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory`, "/proc/self/cgroup": "5:memory:/p/a b/d\n", "/sys/fs/cgroup/memory/d/memory.limit_in_bytes": "1000"}, 900},
		{"", map[string]string{"/proc/self/mountinfo": v1Subtree, "/proc/self/cgroup": "5:memory:/other\n", "/sys/fs/cgroup/memory/memory.limit_in_bytes": "3000"}, 0},
		{"", map[string]string{"/proc/self/cgroup": "0::/\n", "/sys/fs/cgroup/memory.max": "2000"}, 0},
		{"1600MiB", map[string]string{"/proc/self/mountinfo": v2, "/proc/self/cgroup": "0::/\n", "/sys/fs/cgroup/memory.max": "2000"}, 0},
	} {
		read := func(f string) ([]byte, error) {
			if s, ok := c.files[f]; ok {
				return []byte(s), nil
			}
			return nil, errors.New("absent")
		}
		if got := goMemoryLimit(func(string) string { return c.env }, read); got != c.want {
			t.Errorf("GOMEMLIMIT %q, files %v: limit = %d; want %d", c.env, c.files, got, c.want)
		}
	}
}
