package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/testserver"
)

const layerKey = "0000000000000000000000000000000000000000000000000000000000000001"

type layerEnv struct {
	e *env
	c *client.Client
}

func newLayerEnv(t *testing.T, l testserver.Limits) layerEnv {
	t.Helper()
	e := newEnvLimits(t, l)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	return layerEnv{e, e.Client(e.nodeGrant("ws1", 1))}
}

func (l layerEnv) put(t *testing.T, typ string, data []byte) string {
	t.Helper()
	shas, err := l.c.PutObjects(context.Background(), []client.Object{{Type: typ, Data: data}})
	if err != nil {
		t.Fatal(err)
	}
	return shas[0]
}

func entry(mode, name, sha string) string {
	raw, _ := gitpack.ParseSHA(sha)
	return mode + " " + name + "\x00" + string(raw[:])
}

func TestLayerRowNeverNamesAMissingObject(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{LayerBulk: 2, LayerBulkBytes: 1})
	ctx := context.Background()
	blob := l.put(t, "blob", []byte("x"))
	ghost := gitpack.Hash(gitpack.Blob, []byte("never stored")).String()
	missingTree := gitpack.Hash(gitpack.Tree, []byte("never stored")).String()
	sub := func(names ...string) string {
		var b strings.Builder
		for i, n := range names {
			b.WriteString(entry("100644", fmt.Sprintf("f%d", i), n))
		}
		return l.put(t, "tree", []byte(b.String()))
	}
	for _, control := range []string{".git", ".JJ"} {
		top := l.put(t, "tree", []byte(entry("40000", control, sub(blob))))
		if _, err := l.c.PutLayer(ctx, layerKey, top, 1, 1); !errors.Is(err, client.ErrObjectInvalid) {
			t.Fatalf("top-level %s: %v, want ErrObjectInvalid", control, err)
		}
	}
	x := l.put(t, "tree", []byte(entry("40000", ".git", sub(blob))))
	modules := l.put(t, "tree", []byte(entry("40000", "x", x)))
	root := l.put(t, "tree", []byte(entry("40000", "node_modules", modules)))
	key := strings.Repeat("b", 64)
	if _, err := l.c.PutLayer(ctx, key, root, 1, 1); err != nil {
		t.Fatal(err)
	}
	if got, err := l.c.Layer(ctx, key); err != nil || got.Tree != root {
		t.Fatalf("read layer = %+v, %v, want tree %s", got, err, root)
	}
	deepGood := sub(blob)
	deepBad := sub(blob, ghost)
	for name, root := range map[string]string{
		"a missing blob in the root":      sub(ghost),
		"a missing blob in a deep tree":   l.put(t, "tree", []byte(entry("40000", "a", sub(blob))+entry("40000", "b", deepBad))),
		"a missing subtree":               l.put(t, "tree", []byte(entry("40000", "a", missingTree))),
		"a missing blob past the bulk":    l.put(t, "tree", []byte(entry("40000", "a", deepGood)+entry("40000", "b", sub(blob, blob))+entry("40000", "c", deepBad))),
		"a name that is a blob, not tree": blob,
		"a gitlink":                       l.put(t, "tree", []byte(entry("160000", "sub", missingTree))),
	} {
		if _, err := l.c.PutLayer(ctx, layerKey, root, 1, 1); err == nil {
			t.Errorf("%s: the row was stored", name)
		} else if name != "a name that is a blob, not tree" && name != "a gitlink" && !errors.Is(err, client.ErrLayerIncomplete) {
			t.Errorf("%s: error = %v, want ErrLayerIncomplete", name, err)
		}
		if got, err := l.c.Layer(ctx, layerKey); !errors.Is(err, client.ErrNotFound) {
			t.Fatalf("%s: row %+v, %v after a refused put", name, got, err)
		}
	}
}

func TestLayerRowIsStoredOnceUnderTheFence(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{LayerBulk: 2})
	ctx := context.Background()
	blob := l.put(t, "blob", []byte("x"))
	a := l.put(t, "tree", []byte(entry("100644", "f", blob)))
	b := l.put(t, "tree", []byte(entry("100755", "f", blob)))
	first, err := l.c.PutLayer(ctx, layerKey, a, 1, 1)
	if err != nil || first.Tree != a {
		t.Fatalf("put = %+v, %v", first, err)
	}
	if again, err := l.c.PutLayer(ctx, layerKey, b, 2, 2); err != nil || again != first {
		t.Errorf("a second put = %+v, %v, want the first row %+v", again, err, first)
	}
	if got, err := l.e.Client(l.e.readGrant(repoText)).Layer(ctx, layerKey); err != nil || got != first {
		t.Errorf("read with a read grant = %+v, %v", got, err)
	}
	other := strings.Repeat("b", 64)
	if _, err := l.e.Client(l.e.readGrant(repoText)).PutLayer(ctx, other, a, 1, 1); err == nil {
		t.Error("a read grant wrote a layer")
	}
	if _, err := l.c.Layer(ctx, other); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("a refused write left the row %v", err)
	}
	if _, err := l.c.PutLayer(ctx, other, strings.ToUpper(a), 1, 1); err == nil {
		t.Error("an uppercase tree name was stored")
	}
	if _, err := l.c.PutLayer(ctx, "short", a, 1, 1); err == nil {
		t.Error("a short key was stored")
	}
	l.e.want(l.e.claim("ws1", 2, repoText), 200, "")
	if _, err := l.c.PutLayer(ctx, strings.Repeat("a", 64), a, 1, 1); !errors.Is(err, client.ErrClaimLost) {
		t.Errorf("put at a stale epoch = %v, want ErrClaimLost", err)
	}
}

func (l layerEnv) treeOf(t *testing.T, size int, seed byte) string {
	t.Helper()
	return l.put(t, "tree", []byte(entry("100644", "f", l.put(t, "blob", bytes.Repeat([]byte{seed}, size)))))
}

func TestLayerCapsDropTheOldestRowAndRefuseTooManyBytes(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{LayerRows: 2, LayerBytes: 100})
	ctx := context.Background()
	key := func(i int) string { return fmt.Sprintf("%064x", i+1) }
	for i := range 2 {
		if _, err := l.c.PutLayer(ctx, key(i), l.treeOf(t, 40, byte(i)), 1, 1); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.c.Layer(ctx, key(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.c.PutLayer(ctx, key(2), l.treeOf(t, 10, 2), 1, 1); err != nil {
		t.Fatalf("a third row: %v", err)
	}
	if _, err := l.c.Layer(ctx, key(0)); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("the least recently used row stays: %v", err)
	}
	if _, err := l.c.Layer(ctx, key(1)); err != nil {
		t.Errorf("a newer row was dropped: %v", err)
	}
	if _, err := l.c.PutLayer(ctx, key(3), l.treeOf(t, 105, 3), 1, 1); !errors.Is(err, client.ErrLayerQuota) {
		t.Errorf("a layer that alone is over the byte cap: %v, want ErrLayerQuota", err)
	}
	if _, err := l.c.Layer(ctx, key(3)); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("a refused layer left a row: %v", err)
	}
	if _, err := l.c.Layer(ctx, key(1)); err != nil {
		t.Errorf("a refused layer dropped a row: %v", err)
	}
}

func TestTheByteCapDropsTheLeastRecentlyUsedRowsUntilTheNewLayerFits(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{LayerBytes: 100})
	ctx := context.Background()
	key := func(i int) string { return fmt.Sprintf("%064x", i+1) }
	for i := range 3 {
		if _, err := l.c.PutLayer(ctx, key(i), l.treeOf(t, 40, byte(i)), 1, 1); err != nil {
			t.Fatalf("layer %d of 40 bytes under a cap of 100: %v", i, err)
		}
	}
	for i, want := range []bool{false, true, true} {
		if _, err := l.c.Layer(ctx, key(i)); (err == nil) != want || (err != nil && !errors.Is(err, client.ErrNotFound)) {
			t.Errorf("row %d: %v, want present = %v", i, err, want)
		}
	}
	if row, err := l.c.PutLayer(ctx, key(3), l.treeOf(t, 100, 3), 1, 1); err != nil || row.Bytes != 100 {
		t.Fatalf("a layer of exactly the cap: %+v, %v", row, err)
	}
	for i := range 3 {
		if _, err := l.c.Layer(ctx, key(i)); !errors.Is(err, client.ErrNotFound) {
			t.Errorf("row %d stays beside a layer that fills the cap: %v", i, err)
		}
	}
}

func TestTheByteCapCountsTheBlobsNotTheReportedBytes(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{LayerBytes: 100})
	ctx := context.Background()
	if _, err := l.c.PutLayer(ctx, strings.Repeat("a", 64), l.treeOf(t, 500, 1), 1, 1); !errors.Is(err, client.ErrLayerQuota) {
		t.Errorf("a layer of 500 bytes that reports 1: %v, want ErrLayerQuota", err)
	}
	row, err := l.c.PutLayer(ctx, strings.Repeat("b", 64), l.treeOf(t, 30, 2), 1<<62, 1<<62)
	if err != nil || row.Bytes != 30 || row.Files != 1 {
		t.Errorf("a layer that reports a huge size = %+v, %v, want the totals of the tree", row, err)
	}
}

func TestAnUnusedLayerRowExpiresAtTheNextWrite(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{LayerAge: 1})
	ctx := context.Background()
	tree := l.put(t, "tree", []byte(entry("100644", "f", l.put(t, "blob", []byte("x")))))
	if _, err := l.c.PutLayer(ctx, strings.Repeat("a", 64), tree, 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := l.c.PutLayer(ctx, strings.Repeat("b", 64), tree, 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := l.c.Layer(ctx, strings.Repeat("a", 64)); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("an unused row stays: %v", err)
	}
}

func TestSharedSubtreesCountOnceWhateverTheBulkLimit(t *testing.T) {
	t.Parallel()
	for _, lim := range []testserver.Limits{{LayerBulk: 1}, {LayerBulk: 2}, {LayerBulk: 100000}, {LayerBulk: 100000, LayerBulkBytes: 1}} {
		bulk := fmt.Sprintf("%+v", lim)
		l := newLayerEnv(t, lim)
		shared := l.treeOf(t, 30, 7)
		deeper := l.put(t, "tree", []byte(entry("40000", "s", shared)))
		root := l.put(t, "tree", []byte(entry("40000", "a", shared)+entry("40000", "b", shared)+entry("40000", "c", deeper)))
		row, err := l.c.PutLayer(context.Background(), strings.Repeat("a", 64), root, 0, 0)
		if err != nil || row.Files != 1 || row.Bytes != 30 {
			t.Errorf("limits %s: row %+v, %v, want 1 file and 30 bytes: each distinct tree counts once", bulk, row, err)
		}
	}
}

func TestTheCheckOfALayerStopsAtTheServerTimeLimit(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{LayerTimeout: 1})
	ctx := context.Background()
	key := strings.Repeat("c", 64)
	if _, err := l.c.PutLayer(ctx, key, l.treeOf(t, 5, 9), 0, 0); !errors.Is(err, client.ErrLayerTimeout) {
		t.Errorf("a check past the time limit: %v, want ErrLayerTimeout", err)
	}
	if _, err := l.c.Layer(ctx, key); !errors.Is(err, client.ErrNotFound) {
		t.Errorf("a check that timed out before the insert left a row: %v", err)
	}
}

func TestTheCheckOfALayerIsASpanUnderItsRoute(t *testing.T) {
	t.Parallel()
	traceInMemory()
	l := newLayerEnv(t, testserver.Limits{LayerBulk: 1})
	root := l.put(t, "tree", []byte(entry("40000", "a", l.treeOf(t, 5, 1))+entry("40000", "b", l.treeOf(t, 6, 2))))
	trace := "4bf92f3577b34da6a3ce929d0e0e4736"
	body, _ := json.Marshal(map[string]any{"tree": root, "files": 0, "bytes": 0})
	req, _ := http.NewRequest(http.MethodPut, l.e.url+"/v1/vcs/layers/"+strings.Repeat("d", 64), bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+l.e.nodeGrant("ws1", 1))
	req.Header.Set("traceparent", "00-"+trace+"-00f067aa0ba902b7-01")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("put = %v, %v", resp, err)
	}
	_ = resp.Body.Close()
	serves := map[string]bool{}
	var verify map[string]int64
	var parent string
	for _, s := range spans.GetSpans() {
		if s.SpanContext.TraceID().String() != trace {
			continue
		}
		if strings.HasPrefix(s.Name, "vcs.serve.") {
			serves[s.SpanContext.SpanID().String()] = true
		}
		if s.Name == "vcs.layer.verify" {
			parent, verify = s.Parent.SpanID().String(), map[string]int64{}
			for _, kv := range s.Attributes {
				if kv.Value.Type().String() == "INT64" {
					verify[string(kv.Key)] = kv.Value.AsInt64()
				}
			}
		}
	}
	if verify == nil || !serves[parent] {
		t.Fatalf("no vcs.layer.verify span under a serve span: %v %v", verify, serves)
	}
	if verify["trees"] != 3 || verify["blobs"] != 2 || verify["entries"] != 4 || verify["bulk_reads"] < 2 {
		t.Errorf("verify counts %v, want 3 trees, 2 blobs, 4 entries and at least 2 bulk reads", verify)
	}
}

func TestTreeReadStopsAtTheBulkLimitsAndRefusesMoreEntries(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{LayerBulk: 5, LayerBulkBytes: 1})
	ctx := context.Background()
	root := l.put(t, "tree", []byte(entry("40000", "a", l.treeOf(t, 5, 1))+entry("40000", "b", l.treeOf(t, 6, 2))))
	got, err := l.c.Trees(ctx, root, 5)
	if err != nil || len(got.Trees) != 1 || got.Trees[0].SHA != root {
		t.Errorf("a read past the byte limit: %d trees, %v, want only the root tree", len(got.Trees), err)
	}
	if _, err := l.c.Trees(ctx, root, 6); err == nil {
		t.Error("max_entries above the entry limit of the server was accepted")
	}
}

func TestLayersByBaseListNewestFirstAndOnlyOfTheGrantRepo(t *testing.T) {
	t.Parallel()
	l := newLayerEnv(t, testserver.Limits{})
	ctx := context.Background()
	tree := l.put(t, "tree", []byte(entry("100644", "f", l.put(t, "blob", []byte("x")))))
	base := strings.Repeat("e", 64)
	for _, k := range []string{layerKey, strings.Repeat("c", 64)} {
		if _, err := l.c.PutLayerBase(ctx, k, base, tree, 1, 1); err != nil {
			t.Fatal(err)
		}
	}
	got, err := l.c.LayersByBase(ctx, base)
	if err != nil || len(got) != 2 || got[0].Base != base || got[0].LastUsedAt.Before(got[1].LastUsedAt) {
		t.Fatalf("by base = %+v, %v", got, err)
	}
	if none, err := l.c.LayersByBase(ctx, strings.Repeat("f", 64)); err != nil || len(none) != 0 {
		t.Errorf("unknown base = %+v, %v", none, err)
	}
	for _, bad := range []string{"", "xyz", strings.ToUpper(base)} {
		if _, err := l.c.LayersByBase(ctx, bad); err == nil {
			t.Errorf("base %q was accepted", bad)
		}
	}
	if _, err := l.c.PutLayerBase(ctx, strings.Repeat("b", 64), "short", tree, 1, 1); err == nil {
		t.Error("a malformed base was stored")
	}
}
