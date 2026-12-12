//go:build linux

package lower

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// BenchmarkMountedLower times the stat, readdir and read rows of fsbench on the lower layer mounted through the
// kernel, once for each FUSE server, on a fresh mount for each iteration. It needs root and /dev/fuse.
func BenchmarkMountedLower(b *testing.B) {
	if os.Geteuid() != 0 {
		b.Skip("the benchmark needs root")
	}
	bt := buildBenchTree(b, 4, 200)
	rows := map[string]func(b *testing.B, mnt string){
		"stat-first": func(b *testing.B, mnt string) {
			for _, p := range bt.paths {
				if _, err := os.Lstat(filepath.Join(mnt, p)); err != nil {
					b.Fatal(err)
				}
			}
		},
		"readdir": func(b *testing.B, mnt string) {
			for _, d := range bt.dirs {
				if _, err := os.ReadDir(filepath.Join(mnt, d)); err != nil {
					b.Fatal(err)
				}
			}
		},
		"read": func(b *testing.B, mnt string) {
			for _, p := range bt.jsons {
				if _, err := os.ReadFile(filepath.Join(mnt, p)); err != nil {
					b.Fatal(err)
				}
			}
		},
	}
	for _, row := range []string{"stat-first", "readdir", "read"} {
		for _, bridge := range mountedBridges {
			b.Run(row+"/"+bridge, func(b *testing.B) {
				for range b.N {
					b.StopTimer()
					v, err := New(b.Context(), Config{Store: bt.cache.Store, Cache: bt.cache, Tree: bt.root, TreeTime: time.Unix(1, 0)})
					if err != nil {
						b.Fatal(err)
					}
					mnt := b.TempDir()
					unmount, err := mountBench(b, v, mnt, bridge)
					if err != nil {
						v.Close()
						if os.Getenv("MOTTE_TEST_REQUIRE_FUSE") != "" {
							b.Fatalf("the kernel mount failed: %v", err)
						}
						b.Skipf("the kernel mount failed: %v", err)
					}
					b.StartTimer()
					func() {
						defer func() {
							b.StopTimer()
							if err := unmount(); err != nil {
								b.Errorf("unmount: %v", err)
							}
							v.Close()
						}()
						rows[row](b, mnt)
					}()
				}
			})
		}
	}
}

func mountFUSEBench(b *testing.B, v *VFS, mnt, bridge string) (func() error, error) {
	srv, err := v.MountFUSE(b.Context(), mnt, MountOpts{DirectMount: true, Bridge: bridge})
	if err != nil {
		return nil, err
	}
	return srv.Unmount, nil
}
