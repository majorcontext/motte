//go:build linux

package fuseoverlay

import "slices"

// Retained returns the directories of the servers that no volume has: those that run on after their unmount, and those of
// a mount that could not be removed.
func (t *Transport) Retained() []string {
	t.shared.mu.Lock()
	defer t.shared.mu.Unlock()
	out := t.shared.retained.Dirs()
	for _, sh := range t.shared.m {
		if sh.stuck {
			out = append(out, sh.dir)
		}
	}
	slices.Sort(out)
	return out
}
