//go:build linux

package store

func ProveOwnerIn(proc, dir string, pid, pidfd int) (*OwnerProof, string) {
	return proveOwnerOf(proc, dir, pid, pidfd)
}
