package upperstore

import (
	"io"
	"os"
	"sort"
)

// OSDisk is the Disk of the operating system.
type OSDisk struct{}

type osFile struct{ *os.File }

func (f osFile) Sync() error { return fullSync(f.File) }

func (f osFile) Size() (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func (OSDisk) MkdirAll(path string) error { return os.MkdirAll(path, 0o755) }

func (OSDisk) Mkdir(path string) error { return os.Mkdir(path, 0o755) }

func (OSDisk) Create(path string) (File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (OSDisk) Open(path string) (File, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (OSDisk) Rename(oldPath, newPath string) error { return os.Rename(oldPath, newPath) }

func (OSDisk) Remove(path string) error { return os.Remove(path) }

func (OSDisk) ReadDir(path string) ([]Entry, error) {
	des, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	out := make([]Entry, len(des))
	for i, d := range des {
		out[i] = Entry{Name: d.Name(), Dir: d.IsDir()}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (OSDisk) SyncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return fullSync(f)
}

func (OSDisk) Lock(path string) (io.Closer, error) { return lockFile(path) }

func (OSDisk) Point(string) error { return nil }
