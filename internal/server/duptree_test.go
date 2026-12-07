package server_test

import (
	"errors"
	"testing"

	"github.com/majorcontext/motte/client"
)

// A tree that names an entry twice is refused with 400 vcs_object_invalid and a message that says why, so a checkout
// never meets a symlink and a file of one name.
func TestAnObjectPutRefusesATreeThatNamesAnEntryTwice(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	sha := make([]byte, 20)
	tree := append(append([]byte("120000 a\x00"), sha...), append([]byte("100755 a\x00"), sha...)...)
	_, err := e.Client(e.nodeGrant("ws1", 1)).PutObjects(t.Context(), []client.Object{{Type: "tree", Data: tree}})
	refuses(t, err, client.ErrObjectInvalid, 400)
	var ce *client.Error
	if !errors.As(err, &ce) || ce.Message != "a tree names an entry twice" {
		t.Errorf("message = %v, want the reason", err)
	}
}
