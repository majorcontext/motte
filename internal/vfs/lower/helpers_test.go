package lower

import (
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

func putTree(c *store.Cache, t *store.Tree) { c.AddTree(t) }

func blobEntry(name, body string) store.Entry {
	return store.Entry{Name: name, Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte(body)), Size: int64(len(body))}
}
