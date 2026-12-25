//go:build linux

package main

import "testing"

// Catches a daemon that serves without the limit of a stop of the world.
func TestTheDaemonsLimitAStopOfTheWorld(t *testing.T) {
	t.Parallel()
	for name, refused := range map[string]string{"csi": "-handoff-socket=/h", "mount": "-mnt=/m"} {
		n := 0
		if code := run([]string{"motte-vfsd", name, refused}, func() { n++ }); code != 1 || n != 1 {
			t.Errorf("%s: exit code %d, the limit was started %d times", name, code, n)
		}
	}
}
