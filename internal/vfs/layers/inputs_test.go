package layers

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerpack"
)

func TestKeysUseRegularInputsOfAtMost64MiB(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	s := newOn(t, layerpack.Files(root), nil)
	if err := root.WriteFile("regular", []byte("one"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := root.WriteFile("small", []byte("one"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := root.Symlink("small", "link"); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(dir, "regular"), 64<<20+1); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"link", "regular"} {
		d := decl()
		d.Files = []string{name}
		if _, err := s.Key(d); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v, want invalid", name, err)
		}
	}

	if err := syscall.Mkfifo(filepath.Join(dir, "pipe"), 0600); err != nil {
		t.Fatal(err)
	}
	d := decl()
	d.Files = []string{"pipe"}
	if _, err := s.Pack(t.Context(), d); !errors.Is(err, ErrInvalid) {
		t.Errorf("pipe: %v", err)
	}
	s.Close()
}

type heldInputs struct {
	fs.FS
	entered, release chan struct{}
}

func (h heldInputs) Open(name string) (fs.File, error) {
	select {
	case h.entered <- struct{}{}:
		if name == "pnpm-lock.yaml" {
			<-h.release
		}
	default:
		return nil, fs.ErrInvalid
	}
	return h.FS.Open(name)
}

func TestTwoRequestsCanReadLayerInputs(t *testing.T) {
	t.Parallel()
	h := heldInputs{tree("one"), make(chan struct{}, 2), make(chan struct{})}
	s := New(t.Context(), h, nil, layerpack.Limits{}, nil)
	done := make(chan error, 2)
	for range 2 {
		go func() { _, err := s.Key(decl()); done <- err }()
	}
	<-h.entered
	<-h.entered
	third := decl()
	third.Files = []string{"third"}
	if _, err := s.Key(third); !errors.Is(err, ErrBusy) {
		t.Errorf("third key: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	close(h.release)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Pack(ctx, decl()); !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: %v", err)
	}
}

type keyFiles struct{ fs.FS }
type keyFile struct{ fs.File }

func (f keyFiles) Open(name string) (fs.File, error) {
	v, err := f.FS.Open(name)
	return keyFile{v}, err
}
func (f keyFile) Read(p []byte) (int, error) {
	if cap(p) > 128<<10 {
		return 0, errors.New("input buffer exceeds 128 KiB")
	}
	return f.File.Read(p)
}
func TestLayerKeysUseOneBoundedBufferAndMatchWholeFiles(t *testing.T) {
	t.Parallel()
	for _, data := range []string{"", "small", strings.Repeat("x", 1<<20)} {
		d := decl()
		want, err := KeyOf(func(string) (gitpack.SHA, error) { return gitpack.Hash(gitpack.Blob, []byte(data)), nil }, d)
		if err != nil {
			t.Fatal(err)
		}
		s := newOn(t, keyFiles{tree(data)}, nil)
		if got, err := s.Key(d); err != nil || got != want {
			t.Errorf("%d bytes: %s, %v; want %s", len(data), got, err, want)
		}
	}
}
