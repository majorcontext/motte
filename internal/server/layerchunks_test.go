package server_test

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerchunk"
	"go.majorcontext.com/motte/testserver"
)

func chunkOf(t *testing.T, data ...string) (name string, raw []byte) {
	t.Helper()
	blobs := make([]layerchunk.Blob, len(data))
	for i, d := range data {
		blobs[i] = layerchunk.Blob{SHA: gitpack.Hash(gitpack.Blob, []byte(d)), Size: int64(len(d))}
	}
	var b bytes.Buffer
	if err := layerchunk.Write(&b, blobs, func(i int) ([]byte, error) { return []byte(data[i]), nil }); err != nil {
		t.Fatal(err)
	}
	name, err := layerchunk.Name(blobs)
	if err != nil {
		t.Fatal(err)
	}
	return name, b.Bytes()
}

func putChunk(t *testing.T, c *client.Client, data ...string) (name string, raw []byte) {
	t.Helper()
	name, raw = chunkOf(t, data...)
	if got, err := c.PutLayerChunk(t.Context(), name, int64(len(raw)), bytes.NewReader(raw)); err != nil || got.Name != name || got.Stored != int64(len(raw)) {
		t.Fatalf("put = %+v, %v", got, err)
	}
	return name, raw
}

func TestALayerIsReadBackInItsChunks(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{})
	ctx := t.Context()
	if _, err := l.c.ClaimLayerChunks(ctx, layerKey); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("claim of a layer that is not stored = %v", err)
	}
	tree := l.treeOf(t, 1, 'a')
	if _, err := l.c.PutLayer(ctx, layerKey, tree, 1, 1); err != nil {
		t.Fatal(err)
	}
	l.e.want(l.e.claim("ws2", 1, repoText), 200, "")
	other, reader := l.e.Client(l.e.nodeGrant("ws2", 1)), l.e.Client(l.e.readGrant(repoText))
	claim := func(c *client.Client, want string) {
		t.Helper()
		if got, err := c.ClaimLayerChunks(ctx, layerKey); err != nil || got != want {
			t.Fatalf("claim = %q, %v, want %q", got, err, want)
		}
	}
	claim(l.c, api.LayerChunksBuild)
	claim(other, api.LayerChunksBusy)
	claim(l.c, api.LayerChunksBuild)
	if _, err := reader.LayerChunks(ctx, layerKey); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("list of a layer without one = %v", err)
	}

	big := strings.Repeat("motte ", layerchunk.MaxBlob/6)
	a, rawA := putChunk(t, l.c, "one", big)
	b, _ := putChunk(t, l.c, "two")
	if again, _ := putChunk(t, other, "one", big); again != a {
		t.Errorf("a second writer named the chunk %s, want %s", again, a)
	}
	missing, _ := chunkOf(t, "never stored")
	if _, err := l.c.PutLayerChunks(ctx, layerKey, "", []string{a, missing}); !errors.Is(err, client.ErrLayerIncomplete) {
		t.Errorf("list with a chunk that is not stored = %v", err)
	}
	if _, err := l.c.PutLayerChunks(ctx, layerKey, l.treeOf(t, 1, 'b'), []string{b, a}); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("list of another tree = %v, want ErrNotFound", err)
	}
	if _, err := l.c.PutLayerChunks(ctx, layerKey, "tree", []string{b, a}); err == nil || errors.Is(err, client.ErrNotFound) {
		t.Errorf("list of a tree that is no object name = %v, want a refusal", err)
	}
	list, err := l.c.PutLayerChunks(ctx, layerKey, tree, []string{b, a})
	if err != nil || len(list) != 2 || list[0].Name != b || list[1].Name != a || list[1].Stored != int64(len(rawA)) || list[1].Plain != int64(48+3+len(big)) || list[1].Blobs != 2 {
		t.Fatalf("list = %+v, %v", list, err)
	}
	claim(other, api.LayerChunksStored)
	if got, err := reader.LayerChunks(ctx, layerKey); err != nil || len(got) != 2 || got[1] != list[1] {
		t.Errorf("read of the list = %+v, %v", got, err)
	}
	size, rc, err := reader.OpenLayerChunk(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if got, err := io.ReadAll(rc); err != nil || size != int64(len(rawA)) || !bytes.Equal(got, rawA) {
		t.Errorf("read %d bytes of %d (%v), want the stored ones", len(got), size, err)
	}
}

// TestAChunkThatIsNotItsNameIsNotStored: nodes of other workspaces read a stored chunk, so the store checks it.
func TestAChunkThatIsNotItsNameIsNotStored(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{})
	ctx := t.Context()
	name, raw := chunkOf(t, "one", "two")
	if _, err := l.c.PutLayerChunk(ctx, name, int64(len(raw)), bytes.NewReader(raw)); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("put into a repository without a layer = %v, want ErrNotFound", err)
	}
	l.treeOf(t, 1, 'a')
	other, _ := chunkOf(t, "three")
	put := func(c *client.Client, name string, raw []byte) error {
		_, err := c.PutLayerChunk(ctx, name, int64(len(raw)), bytes.NewReader(raw))
		return err
	}
	for what, c := range map[string]struct {
		name string
		raw  []byte
	}{
		"another name":       {other, raw},
		"a cut chunk":        {name, raw[:len(raw)-1]},
		"a changed byte":     {name, append(bytes.Clone(raw[:len(raw)-1]), raw[len(raw)-1]^1)},
		"a byte more":        {name, append(bytes.Clone(raw), 0)},
		"no byte":            {name, nil},
		"a name in capitals": {strings.ToUpper(name), raw},
	} {
		if err := put(l.c, c.name, c.raw); err == nil {
			t.Errorf("%s was stored", what)
		}
		for _, n := range []string{name, other} {
			if _, _, err := l.c.OpenLayerChunk(ctx, n); !errors.Is(err, client.ErrNotFound) {
				t.Errorf("%s: the chunk is there: %v", what, err)
			}
		}
	}
	if err := put(l.e.Client(l.e.readGrant(repoText)), name, raw); err == nil {
		t.Error("a read grant stored a chunk")
	}
	if err := put(l.c, name, raw); err != nil {
		t.Fatal(err)
	}
	for _, names := range [][]string{nil, {name, name}, {"short"}, make([]string, 129)} {
		if _, err := l.c.PutLayerChunks(ctx, layerKey, "", names); err == nil || errors.Is(err, client.ErrNotFound) {
			t.Errorf("a list of %d names = %v, want a refusal of the request", len(names), err)
		}
	}
	const elsewhere = "gh:acme/elsewhere"
	l.e.want(l.e.claim("ws9", 1, elsewhere), 200, "")
	if _, _, err := l.e.Client(l.e.readGrant(elsewhere)).OpenLayerChunk(ctx, name); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("read of a chunk of another repository = %v", err)
	}
	l.e.want(l.e.claim("ws1", 2, repoText), 200, "")
	if err := put(l.c, other, raw); !errors.Is(err, client.ErrClaimLost) {
		t.Errorf("put at a stale epoch = %v, want ErrClaimLost", err)
	}
}
