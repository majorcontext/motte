package volumetree

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func Remove(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, name := filepath.Split(path)
	if name == "" || name == "." || name == ".." {
		return os.ErrInvalid
	}
	parent, err := unix.Openat2(unix.AT_FDCWD, filepath.Clean(dir), &unix.OpenHow{Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_SYMLINKS})
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	if err := remove(ctx, parent, name, (*os.File).Readdirnames); err != nil && !errors.Is(err, unix.ENOENT) {
		return &os.PathError{Op: "remove", Path: path, Err: err}
	}
	return nil
}

func open(parent int, name string) (*os.File, error) {
	fd, err := unix.Openat2(parent, name, &unix.OpenHow{Flags: unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

type level struct {
	dir     *os.File
	name    string
	pending []string
}

func remove(ctx context.Context, parent int, name string, read func(*os.File, int) ([]string, error)) error {
	if err := unix.Unlinkat(parent, name, 0); err != unix.EISDIR {
		return err
	}
	root, err := open(parent, name)
	if err != nil {
		return err
	}
	var stack [8]level
	stack[0] = level{dir: root, name: name}
	depth := 0
	progress := false
	defer func() {
		for i := 0; i <= depth; i++ {
			_ = stack[i].dir.Close()
		}
	}()
	for depth >= 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		top := &stack[depth]
		if len(top.pending) == 0 {
			names, err := read(top.dir, 128)
			if err == io.EOF {
				up := parent
				if depth > 0 {
					up = int(stack[depth-1].dir.Fd())
				}
				err = unix.Unlinkat(up, top.name, unix.AT_REMOVEDIR)
				if err == unix.ENOTEMPTY && depth == 0 && progress {
					progress = false
					if _, err := root.Seek(0, 0); err != nil {
						return err
					}
					continue
				}
				if err != nil && err != unix.ENOENT {
					return err
				}
				progress = progress || err == nil
				_ = top.dir.Close()
				depth--
				continue
			}
			if err != nil {
				return err
			}
			top.pending = names
		}
		entry := top.pending[0]
		top.pending = top.pending[1:]
		fd := int(top.dir.Fd())
		err = unix.Unlinkat(fd, entry, 0)
		if err == nil || err == unix.ENOENT {
			progress = progress || err == nil
			continue
		}
		if err != unix.EISDIR {
			return err
		}
		if depth+1 == len(stack) {
			// A later pass reads promoted directories that appeared behind the root cursor.
			err = unix.Renameat2(fd, entry, int(root.Fd()), rand.Text(), unix.RENAME_NOREPLACE)
			if err != nil && err != unix.ENOENT {
				return err
			}
			progress = progress || err == nil
			continue
		}
		child, err := open(fd, entry)
		if err == unix.ENOENT {
			continue
		}
		if err != nil {
			return err
		}
		depth++
		stack[depth] = level{dir: child, name: entry}
	}
	return nil
}
