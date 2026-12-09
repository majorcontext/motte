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

// HistDir is the directory of the node cache that holds the history packs, one directory for each repository. It has a
// budget of its own, so the eviction of the blobs skips it.
const HistDir = "hist"

var lastEviction sync.Map

type cacheFile struct {
	path string
	size int64
	mod  time.Time
}

func cacheFiles(dir string) (evictable []cacheFile, total int64) {
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return nil
		case d.IsDir():
			if d.Name() == "spool" || d.Name() == HistDir {
				return filepath.SkipDir
			}
		case strings.HasPrefix(d.Name(), tmpPrefix):
		default:
			fi, err := d.Info()
			if err != nil {
				return nil
			}
			total += fi.Size()
			if filepath.Base(filepath.Dir(p)) == "seg" {
				return nil
			}
			evictable = append(evictable, cacheFile{p, fi.Size(), fi.ModTime()})
		}
		return nil
	})
	return evictable, total
}

func dirBytes(dir string) int64 {
	_, total := cacheFiles(dir)
	return total
}

// evictFiles removes the oldest files of blobs until it has freed over bytes, and returns the bytes that it freed. It
// leaves the segments to their store. It reads the size of the directory, so it never trusts a counter.
func evictFiles(dir string, over int64) (freed int64) {
	files, _ := cacheFiles(dir)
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
	}
	return freed
}
