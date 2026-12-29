package lower

import (
	"context"
	"errors"
	"io"
	"io/fs"

	"go.majorcontext.com/motte/internal/vfs/store"
)

// BaseNode is an entry of the base tree that a lookup found. A directory holds its decoded tree, so a later
// read goes through the node and never resolves its path again.
type BaseNode struct {
	path string
	e    store.Entry
	tree *store.Tree
}

// Path is the base path of the node: the origin of an upper node that stands for it.
func (n BaseNode) Path() string { return n.path }

func (n BaseNode) Dir() bool     { return n.tree != nil || n.e.IsDir() || n.e.IsGitlink() }
func (n BaseNode) Symlink() bool { return n.e.IsSymlink() }
func (n BaseNode) Exec() bool    { return n.e.IsExec() }
func (n BaseNode) Size() int64   { return n.e.Size }

// BaseRoot is the root directory of the base tree.
func (v *VFS) BaseRoot() BaseNode { return BaseNode{tree: v.rootTree} }

// BaseResolve finds the node at a base path without loading the tree of a directory at the path. A record of the
// upper store names its origin this way, and the base tree never changes, so the path always names the same node.
func (v *VFS) BaseResolve(ctx context.Context, p string) (BaseNode, error) {
	vw, errno := v.resolveTo(ctx, p, true)
	if errno != 0 {
		return BaseNode{}, errno
	}
	return BaseNode{path: p, e: vw.be, tree: vw.baseTree}, nil
}

// BaseChild finds the entry name of a base directory without loading the tree of a child directory. A missing name
// answers fs.ErrNotExist.
func (v *VFS) BaseChild(ctx context.Context, dir BaseNode, name string) (BaseNode, error) {
	t, err := v.treeOf(ctx, dir)
	if err != nil {
		return BaseNode{}, err
	}
	if t == nil {
		return BaseNode{}, fs.ErrNotExist
	}
	i, ok := v.child(t, name)
	if !ok {
		return BaseNode{}, fs.ErrNotExist
	}
	return BaseNode{path: join(dir.path, name), e: t.Entries[i]}, nil
}

// BaseChildren lists the entries of a base directory in tree order. A listed directory loads its own tree only
// when it is looked up or listed.
func (v *VFS) BaseChildren(ctx context.Context, dir BaseNode) ([]BaseNode, error) {
	t, err := v.treeOf(ctx, dir)
	if err != nil || t == nil {
		return nil, err
	}
	out := make([]BaseNode, 0, len(t.Entries))
	for i, e := range t.Entries {
		if v.hides(t, i) {
			continue
		}
		out = append(out, BaseNode{path: join(dir.path, e.Name), e: e})
	}
	return out, nil
}

// treeOf is the tree of a directory node, loaded when the node does not hold it, and nil for a node that is no
// directory.
func (v *VFS) treeOf(ctx context.Context, n BaseNode) (*store.Tree, error) {
	if n.tree != nil || !n.e.IsDir() {
		return n.tree, nil
	}
	return v.c.Tree(ctx, n.e.SHA)
}

// BaseFile is the open blob of a base file.
type BaseFile struct {
	f    store.BlobFile
	size int64
}

func (b *BaseFile) Size() int64 { return b.size }

func (b *BaseFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= b.f.N {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), b.f.N-off))
	m, err := b.f.F.ReadAt(p[:n], b.f.Off+off)
	if m < n {
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return m, err
	}
	if n < len(p) {
		return m, io.EOF
	}
	return m, nil
}

func (b *BaseFile) Close() error { b.f.Close(); return nil }

// BaseOpen opens the blob of a file or symlink. The cache fetches it with the size and hash check of its name.
func (v *VFS) BaseOpen(ctx context.Context, n BaseNode) (*BaseFile, error) {
	f, err := v.openBlob(ctx, n.path, n.e)
	if err != nil {
		return nil, err
	}
	return &BaseFile{f: f, size: n.e.Size}, nil
}

// BaseReadLink returns the target of a base symlink.
func (v *VFS) BaseReadLink(ctx context.Context, n BaseNode) ([]byte, error) {
	return v.c.ReadBlob(ctx, n.e)
}
