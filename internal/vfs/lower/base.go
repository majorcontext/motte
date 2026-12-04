package lower

import (
	"context"
	"io"
	"io/fs"

	"github.com/majorcontext/motte/internal/vfs/store"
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

// BaseResolve finds the node at a base path. A record of the upper store names its origin this way, and the base
// tree never changes, so the path always names the same node.
func (v *VFS) BaseResolve(ctx context.Context, p string) (BaseNode, error) {
	vw, errno := v.resolve(ctx, p)
	if errno != 0 {
		return BaseNode{}, errno
	}
	return BaseNode{path: p, e: vw.be, tree: vw.baseTree}, nil
}

// BaseChild finds the entry name of a base directory. A missing name answers fs.ErrNotExist.
func (v *VFS) BaseChild(ctx context.Context, dir BaseNode, name string) (BaseNode, error) {
	if dir.tree == nil {
		return BaseNode{}, fs.ErrNotExist
	}
	e, ok := dir.tree.Lookup(name)
	if !ok {
		return BaseNode{}, fs.ErrNotExist
	}
	return v.baseNode(ctx, join(dir.path, name), e)
}

// BaseChildren lists the entries of a base directory in tree order.
func (v *VFS) BaseChildren(ctx context.Context, dir BaseNode) ([]BaseNode, error) {
	if dir.tree == nil {
		return nil, nil
	}
	out := make([]BaseNode, 0, len(dir.tree.Entries))
	for _, e := range dir.tree.Entries {
		n, err := v.baseNode(ctx, join(dir.path, e.Name), e)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

func (v *VFS) baseNode(ctx context.Context, p string, e store.Entry) (BaseNode, error) {
	n := BaseNode{path: p, e: e}
	if e.IsDir() {
		t, err := v.c.Tree(ctx, e.SHA)
		if err != nil {
			return BaseNode{}, err
		}
		n.tree = t
	}
	return n, nil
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
	n := min(int64(len(p)), b.f.N-off)
	m, err := b.f.F.ReadAt(p[:n], b.f.Off+off)
	if err == nil && m < len(p) {
		err = io.EOF
	}
	return m, err
}

func (b *BaseFile) Close() error { b.f.Close(); return nil }

// BaseOpen opens the blob of a file or symlink. The cache fetches it with the size and hash check of its name.
func (v *VFS) BaseOpen(ctx context.Context, n BaseNode) (*BaseFile, error) {
	f, err := v.c.Open(ctx, n.e, nil)
	if err != nil {
		return nil, err
	}
	return &BaseFile{f: f, size: n.e.Size}, nil
}

// BaseReadLink returns the target of a base symlink.
func (v *VFS) BaseReadLink(ctx context.Context, n BaseNode) ([]byte, error) {
	return v.c.ReadBlob(ctx, n.e)
}
