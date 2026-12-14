//go:build !darwin

package nfs

import "path/filepath"

func mountTable() (map[string]mountInfo, error) { return nil, nil }

func canonDir(dir string) (string, bool, error) {
	p, err := filepath.EvalSymlinks(dir)
	return p, false, err
}
