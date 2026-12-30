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
	if err := remove(ctx, parent, name); err != nil && !errors.Is(err, unix.ENOENT) {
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

func remove(ctx context.Context, parent int, name string) error {
	if err := unix.Unlinkat(parent, name, 0); err != unix.EISDIR {
		return err
	}
	root, err := open(parent, name)
	if err != nil {
		return err
	}
	defer root.Close()
	fd := int(root.Fd())
	for {
		if err := scan(ctx, root, func(entry string) error {
			if err := unix.Unlinkat(fd, entry, 0); err != unix.EISDIR {
				return err
			}
			child, err := open(fd, entry)
			if err != nil {
				return err
			}
			defer child.Close()
			below := int(child.Fd())
			// Put the next level beside its parent, so no stack of open directories survives the move.
			if err := scan(ctx, child, func(n string) error {
				if err := unix.Unlinkat(below, n, 0); err != unix.EISDIR {
					return err
				}
				return unix.Renameat2(below, n, fd, rand.Text(), unix.RENAME_NOREPLACE)
			}); err != nil {
				return err
			}
			return unix.Unlinkat(fd, entry, unix.AT_REMOVEDIR)
		}); err != nil {
			return err
		}
		if err := unix.Unlinkat(parent, name, unix.AT_REMOVEDIR); err != unix.ENOTEMPTY {
			return err
		}
		if _, err := root.Seek(0, 0); err != nil {
			return err
		}
	}
}

func scan(ctx context.Context, dir *os.File, visit func(string) error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := dir.Readdirnames(128)
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(name); err != nil && !errors.Is(err, unix.ENOENT) {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
