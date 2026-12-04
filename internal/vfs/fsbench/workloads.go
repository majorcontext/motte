package fsbench

import (
	"bytes"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"time"
)

func runCreate(e *env) ([]OpStat, error) {
	s, err := e.timeEach("create", func(i int) error { return e.fs.Create(e.files[i], e.payloads[i]) }, nil)
	if err != nil {
		return nil, err
	}
	return []OpStat{s}, e.expectEntries(e.dir, e.cfg.Files)
}

func runStat(e *env, op string, warm bool) ([]OpStat, error) {
	if err := e.populate(); err != nil {
		return nil, err
	}
	var size int64
	do := func(i int) error {
		fi, err := e.fs.Lstat(e.files[i])
		if err == nil {
			size = fi.Size()
		}
		return err
	}
	check := func(int) error {
		if size != int64(e.cfg.PayloadBytes) {
			return fmt.Errorf("size %d, want %d", size, e.cfg.PayloadBytes)
		}
		return nil
	}
	if warm {
		if _, err := e.timeEach(op, do, check); err != nil {
			return nil, err
		}
	}
	s, err := e.timeEach(op, do, check)
	return []OpStat{s}, err
}

func runRead(e *env) ([]OpStat, error) {
	if err := e.populate(); err != nil {
		return nil, err
	}
	var got []byte
	s, err := e.timeEach("read", func(i int) (err error) {
		got, err = e.fs.ReadFile(e.files[i])
		return err
	}, func(i int) error {
		if !bytes.Equal(got, e.payloads[i]) {
			return fmt.Errorf("read %d bytes that differ from the %d written", len(got), len(e.payloads[i]))
		}
		return nil
	})
	return []OpStat{s}, err
}

func runReaddir(e *env) ([]OpStat, error) {
	if err := e.populate(); err != nil {
		return nil, err
	}
	start := time.Now()
	entries, err := e.fs.ReadDir(e.dir)
	d := time.Since(start)
	if err != nil {
		return nil, err
	}
	if err := checkEntries(e.dir, entries, e.cfg.Files); err != nil {
		return nil, err
	}
	s := summarize("readdir", []time.Duration{d})
	s.Entries = len(entries)
	return []OpStat{s}, nil
}

func runRename(e *env) ([]OpStat, error) {
	if err := e.populate(); err != nil {
		return nil, err
	}
	renamed := make([]string, len(e.files))
	for i, p := range e.files {
		renamed[i] = p + ".r"
	}
	s, err := e.timeEach("rename", func(i int) error { return e.fs.Rename(e.files[i], renamed[i]) }, nil)
	if err != nil {
		return nil, err
	}
	entries, err := e.fs.ReadDir(e.dir)
	if err != nil {
		return nil, err
	}
	if err := checkEntries(e.dir, entries, e.cfg.Files); err != nil {
		return nil, err
	}
	for _, en := range entries {
		if !strings.HasSuffix(en.Name(), ".r") {
			return nil, fmt.Errorf("entry %s was not renamed", en.Name())
		}
	}
	return []OpStat{s}, nil
}

func runUnlink(e *env) ([]OpStat, error) {
	if err := e.populate(); err != nil {
		return nil, err
	}
	s, err := e.timeEach("unlink", func(i int) error { return e.fs.Remove(e.files[i]) }, nil)
	if err != nil {
		return nil, err
	}
	return []OpStat{s}, e.expectEntries(e.dir, 0)
}

func runMkdirTree(e *env) ([]OpStat, error) {
	dirs := []string{e.dir}
	level := []string{e.dir}
	for range e.cfg.Depth {
		var next []string
		for _, parent := range level {
			for j := range e.cfg.Fanout {
				next = append(next, filepath.Join(parent, fmt.Sprintf("d%d", j)))
			}
		}
		dirs = append(dirs, next...)
		level = next
	}
	dirs = dirs[1:]
	if len(dirs) == 0 {
		return nil, fmt.Errorf("mkdir-tree needs depth and fanout above 0")
	}
	mk := make([]time.Duration, 0, len(dirs))
	for _, d := range dirs {
		start := time.Now()
		err := e.fs.Mkdir(d)
		mk = append(mk, time.Since(start))
		if err != nil {
			return nil, err
		}
	}
	paths := make([]string, e.cfg.Files)
	for i := range paths {
		paths[i] = filepath.Join(dirs[i%len(dirs)], fmt.Sprintf("f%06d", i))
	}
	files, err := e.timeEach("tree-create", func(i int) error { return e.fs.Create(paths[i], e.payloads[i]) }, nil)
	if err != nil {
		return nil, err
	}
	nf, nd, err := e.countTree(e.dir)
	if err != nil {
		return nil, err
	}
	if nf != e.cfg.Files || nd != len(dirs) {
		return nil, fmt.Errorf("tree has %d files and %d dirs, want %d and %d", nf, nd, e.cfg.Files, len(dirs))
	}
	return []OpStat{summarize("mkdir", mk), files}, nil
}

func (e *env) countTree(dir string) (files, dirs int, err error) {
	entries, err := e.fs.ReadDir(dir)
	if err != nil {
		return 0, 0, err
	}
	for _, en := range entries {
		if !en.IsDir() {
			files++
			continue
		}
		dirs++
		f, d, err := e.countTree(filepath.Join(dir, en.Name()))
		if err != nil {
			return 0, 0, err
		}
		files, dirs = files+f, dirs+d
	}
	return files, dirs, nil
}

func runWriteLarge(e *env) ([]OpStat, error) {
	const mib = 1 << 20
	chunk := make([]byte, mib)
	rand.New(rand.NewSource(1)).Read(chunk)
	path := filepath.Join(e.dir, "large")
	start := time.Now()
	err := e.fs.WriteSync(path, chunk, e.cfg.LargeMiB)
	d := time.Since(start)
	if err != nil {
		return nil, err
	}
	fi, err := e.fs.Lstat(path)
	if err != nil {
		return nil, err
	}
	if want := int64(e.cfg.LargeMiB) * mib; fi.Size() != want {
		return nil, fmt.Errorf("large file has %d bytes, want %d", fi.Size(), want)
	}
	got, err := e.fs.ReadFile(path)
	if err != nil {
		return nil, err
	}
	for i := range e.cfg.LargeMiB {
		if i*mib+mib > len(got) || !bytes.Equal(got[i*mib:(i+1)*mib], chunk) {
			return nil, fmt.Errorf("large file differs from the written data in MiB %d", i)
		}
	}
	s := summarize("write-large", []time.Duration{d})
	s.MBPerSec = float64(fi.Size()) / 1e6 / d.Seconds()
	return []OpStat{s}, nil
}

func runSync(e *env) ([]OpStat, error) {
	paths := make([]string, e.cfg.SyncReps*e.cfg.SyncWrites)
	for i := range paths {
		paths[i] = filepath.Join(e.dir, fmt.Sprintf("s%06d", i))
	}
	samples := make([]time.Duration, 0, e.cfg.SyncReps)
	for rep := range e.cfg.SyncReps {
		for k := range e.cfg.SyncWrites {
			if err := e.fs.Create(paths[rep*e.cfg.SyncWrites+k], e.payloads[k%len(e.payloads)]); err != nil {
				return nil, err
			}
		}
		start := time.Now()
		err := e.fs.Sync()
		samples = append(samples, time.Since(start))
		if err != nil {
			return nil, fmt.Errorf("sync: %w", err)
		}
	}
	s := summarize("sync", samples)
	for _, d := range samples {
		s.SamplesNS = append(s.SamplesNS, int64(d))
	}
	return []OpStat{s}, e.expectEntries(e.dir, e.cfg.SyncReps*e.cfg.SyncWrites)
}
