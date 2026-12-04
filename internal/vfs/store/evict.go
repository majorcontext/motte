package store

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

var lastFileEviction atomic.Int64

type cacheFile struct {
	path string
	size int64
	at   int64
}

// evictFiles walks the directory, so it runs at most once in 30 seconds.
func evictFiles(dir string, max int64) {
	now := time.Now().UnixNano()
	if last := lastFileEviction.Load(); now-last < int64(30*time.Second) || !lastFileEviction.CompareAndSwap(last, now) {
		return
	}
	evictFilesWhile(dir, func() bool { return Tier2Bytes() > max })
}

func evictFilesWhile(dir string, over func() bool) {
	var files []cacheFile
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return nil
		case d.IsDir():
			if d.Name() == "seg" || d.Name() == "spool" {
				return filepath.SkipDir
			}
		case !strings.HasPrefix(d.Name(), tmpPrefix):
			if fi, err := d.Info(); err == nil {
				files = append(files, cacheFile{p, fi.Size(), fi.ModTime().UnixNano()})
			}
		}
		return nil
	})
	slices.SortFunc(files, func(a, b cacheFile) int { return int(a.at - b.at) })
	for _, f := range files {
		if !over() {
			return
		}
		if os.Remove(f.path) == nil {
			tier2Written.Add(-f.size)
			tier2Evictions.Add(1)
		}
	}
}
