//go:build linux

package linux_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

// chunkedLayer stores a layer that is large enough for chunks, and returns its line of a volume record and the SHA-256
// of its files in the order of their names.
func (r *csiRig) chunkedLayer(t *testing.T) (key, record, sum string) {
	t.Helper()
	const files, size = 48, 200 << 10
	rnd, all := rand.NewChaCha8([32]byte{}), sha256.New()
	var objs []gitpack.Object
	var entries []store.Entry
	for i := range files {
		body := make([]byte, size)
		_, _ = rnd.Read(body)
		_, _ = all.Write(body)
		entries = append(entries, store.Entry{Name: fmt.Sprintf("wide%02d", i), Mode: 0o100644, SHA: put(t, &objs, gitpack.Blob, body)})
	}
	tree := put(t, &objs, gitpack.Tree, store.EncodeTree(entries)).String()
	mustf(t, r.store.PutObjects(t.Context(), objs), "put the layer")
	k := sha256.Sum256([]byte(tree))
	key = hex.EncodeToString(k[:])
	_, err := r.store.PutLayer(t.Context(), key, "", tree, files, files*size)
	mustf(t, err, "record the layer")
	return key, key + " tree " + tree, hex.EncodeToString(all.Sum(nil))
}

// Catches a build that leaves a node which the previous release cannot serve: after this build filled the node cache
// from the chunks of a layer and wrote the state of a volume, the previous release starts on the same directories, serves
// that volume with its edits and a new one, and then this build does the same again.
func TestThePreviousReleaseServesANodeThatThisBuildServed(t *testing.T) {
	t.Parallel()
	previous := binary(t, "MOTTE_TEST_VFSD", "")
	r := newPodRig(t)
	key, record, sum := r.chunkedLayer(t)
	check := func(id, edits string) {
		t.Helper()
		if out := r.nodeSh(t, "cat "+filepath.Join(r.target(id), "wide*")+" | sha256sum"); strings.Fields(out)[0] != sum {
			t.Fatalf("the layer of the volume %s has the sum %s, want %s\n%s", id, out, sum, r.old.dump())
		}
		if out := r.nodeSh(t, "cat "+filepath.Join(r.target(id), "edits")); out != edits {
			t.Fatalf("the volume %s holds the edits %q, want %q", id, out, edits)
		}
	}
	edit := func(id, line string) { r.nodeSh(t, "echo "+line+" >> "+filepath.Join(r.target(id), "edits")) }
	next := func(uid, bin string) {
		t.Helper()
		r.old.terminate(t)
		r.old = r.pod(t, bin, uid)
		r.old.mustBecomeReady(t)
	}

	r.seed(t, "v2", record)
	r.publish(t, "v2")
	edit("v2", "first")
	for {
		list, err := r.store.LayerChunks(t.Context(), key)
		if len(list) > 0 {
			break
		}
		if err != nil && !errors.Is(err, client.ErrNotFound) {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond) //lint:allow wallclock the build of the chunks in another process has no event
	}
	r.old.terminate(t)
	mustf(t, os.RemoveAll(filepath.Join(r.state, "cache")), "empty the node cache")
	r.old = r.pod(t, r.old.bin, "chunks")
	r.old.mustBecomeReady(t)
	r.publish(t, "v2")
	if line := r.old.mustLog(t, "vfs.layer.fill"); !strings.Contains(line, `"source":"chunks"`) || !strings.Contains(line, `"outcome":"done"`) {
		t.Fatalf("the layer was not read from its chunks: %s", line)
	}
	check("v2", "first\n")

	next("back", previous)
	r.publish(t, "v2")
	check("v2", "first\n")
	edit("v2", "second")
	r.seed(t, "v3", record)
	r.publish(t, "v3")
	edit("v3", "new")
	check("v3", "new\n")

	next("forward", newHookVFSD(t))
	for id, edits := range map[string]string{"v2": "first\nsecond\n", "v3": "new\n"} {
		r.publish(t, id)
		check(id, edits)
		r.unpublish(t, id)
	}
}
