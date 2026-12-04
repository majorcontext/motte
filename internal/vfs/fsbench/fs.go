package fsbench

import (
	"io/fs"
	"os"
)

type FS interface {
	Mkdir(path string) error
	Create(path string, data []byte) error
	Lstat(path string) (fs.FileInfo, error)
	ReadFile(path string) ([]byte, error)
	ReadDir(path string) ([]fs.DirEntry, error)
	Rename(oldPath, newPath string) error
	Remove(path string) error
	RemoveAll(path string) error
	WriteSync(path string, chunk []byte, chunks int) error
	Sync() error
	FSType(dir string) (string, error)
}

type OS struct{}

func (OS) Mkdir(path string) error { return os.Mkdir(path, 0o755) }

func (OS) Create(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (OS) Lstat(path string) (fs.FileInfo, error)     { return os.Lstat(path) }
func (OS) ReadFile(path string) ([]byte, error)       { return os.ReadFile(path) }
func (OS) ReadDir(path string) ([]fs.DirEntry, error) { return os.ReadDir(path) }
func (OS) Rename(oldPath, newPath string) error       { return os.Rename(oldPath, newPath) }
func (OS) Remove(path string) error                   { return os.Remove(path) }
func (OS) RemoveAll(path string) error                { return os.RemoveAll(path) }
func (OS) Sync() error                                { return syncAll() }
func (OS) FSType(dir string) (string, error)          { return fsType(dir) }

func (OS) WriteSync(path string, chunk []byte, chunks int) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	for range chunks {
		if _, err := f.Write(chunk); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
