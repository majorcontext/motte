package store

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

var lastEviction sync.Map

type cacheFile struct {
	path string
	size int64
	mod  time.Time
}

func cacheFiles(dir string, segments bool) (evictable []cacheFile, total int64) {
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return nil
		case d.IsDir():
			if d.Name() == "spool" {
				return filepath.SkipDir
			}
		case strings.HasPrefix(d.Name(), tmpPrefix):
		default:
			fi, err := d.Info()
			if err != nil {
				return nil
			}
			total += fi.Size()
			isSeg := filepath.Base(filepath.Dir(p)) == "seg"
			if isSeg && (!segments || strings.HasSuffix(d.Name(), idxExt) || !hasSidecar(p)) {
				return nil
			}
			evictable = append(evictable, cacheFile{p, fi.Size(), fi.ModTime()})
		}
		return nil
	})
	return evictable, total
}

func dirBytes(dir string) int64 {
	_, total := cacheFiles(dir, false)
	return total
}

// evictFiles removes the oldest files of blobs, and the sealed segments when segments is set, until it has freed over
// bytes, and returns the bytes that it freed. It reads the size of the directory, so it never trusts a counter.
func evictFiles(dir string, over int64, segments bool) (freed int64) {
	files, _ := cacheFiles(dir, segments)
	slices.SortFunc(files, func(a, b cacheFile) int { return a.mod.Compare(b.mod) })
	for _, f := range files {
		if freed >= over {
			break
		}
		if os.Remove(f.path) != nil {
			continue
		}
		freed += f.size
		tier2Evictions.Add(1)
		if strings.HasSuffix(f.path, segExt) {
			side := strings.TrimSuffix(f.path, segExt) + idxExt
			if fi, err := os.Stat(side); err == nil && os.Remove(side) == nil {
				freed += fi.Size()
			}
		}
	}
	return freed
}

func hasSidecar(seg string) bool {
	_, err := os.Stat(strings.TrimSuffix(seg, segExt) + idxExt)
	return err == nil
}
