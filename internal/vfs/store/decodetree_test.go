package store_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

// A tree that lists one name twice must not decode: a checkout would write the second entry through the first.
func TestDecodeTreeRefusesADuplicateEntryName(t *testing.T) {
	t.Parallel()
	sha := gitpack.Hash(gitpack.Blob, []byte("x")).String()
	entry := func(name, mode string) api.TreeEntry {
		return api.TreeEntry{Name: base64.StdEncoding.EncodeToString([]byte(name)), Mode: mode, SHA: sha}
	}
	for name, es := range map[string][]api.TreeEntry{
		"symlink then file": {entry("a", "120000"), entry("a", "100755")},
		"two files":         {entry("a", "100644"), entry("b", "100644"), entry("a", "100644")},
	} {
		if _, err := store.DecodeTree(api.Tree{SHA: gitpack.Hash(gitpack.Tree, nil).String(), Entries: es}); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Errorf("%s: DecodeTree = %v, want an error that names the duplicate entry", name, err)
		}
	}
	if _, err := store.DecodeTree(api.Tree{SHA: gitpack.Hash(gitpack.Tree, nil).String(), Entries: []api.TreeEntry{entry("a", "100644"), entry("b", "100644")}}); err != nil {
		t.Errorf("DecodeTree of distinct names = %v, want nil", err)
	}
}
