//go:build linux

package repos

import "github.com/hanwen/go-fuse/v2/fs"

func names(s fs.DirStream, errno error) []string {
	var out []string
	for s.HasNext() {
		e, _ := s.Next()
		out = append(out, e.Name)
	}
	return out
}

func (f *FS) ListRoot() []string {
	s, _ := (&rootNode{f: f}).Readdir(nil)
	return names(s, nil)
}

func (f *FS) ListOwner(owner string) []string {
	s, _ := (&ownerNode{f: f, owner: owner}).Readdir(nil)
	return names(s, nil)
}
