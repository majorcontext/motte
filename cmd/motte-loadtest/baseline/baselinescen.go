package baseline

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/server"
)

type gitpackObject = gitpack.Object

func buildPack(objs []gitpack.Object) ([]byte, []byte, []gitpack.SHA) { return gitpack.Build(objs) }

func bytesReader(b []byte) io.Reader { return bytes.NewReader(b) }

func claimRequest(text string) api.ClaimRequest {
	return api.ClaimRequest{Epoch: 1, Owner: "baseline", Repo: text}
}

func largeBlob(n int, seed uint64) ([]byte, string) {
	data := make([]byte, n)
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed)
	_, _ = rand.NewChaCha8(key).Read(data)
	return data, gitpack.Hash(gitpack.Blob, data).String()
}

func scenarios() []scenario {
	return []scenario{
		{name: "cold_object_read", run: coldObjectRead},
		{name: "warm_object_read", fast: true, run: warmObjectRead},
		{name: "large_blob_stream", run: largeBlobStream},
		{name: "cold_mount", run: coldMount},
		{name: "history_resume", run: historyResume},
		{name: "incremental_snapshot", fast: true, run: incrementalSnapshot},
		{name: "batched_lands", run: batchedLands},
		{name: "compaction_backlog", run: compactionBacklog},
		{name: "repo_delete", run: repoDelete},
		{name: "repo_delete_shared_bucket", run: repoDeleteSharedBucket},
	}
}

func (c *corpus) blobShas() []string {
	var out []string
	for _, p := range c.files {
		n := c.root
		for _, s := range p {
			n = n.kids[s]
		}
		out = append(out, n.sha.String())
	}
	return out
}

func (h *harness) reader(svc *service) *client.Client {
	return h.signerFor(h.repoText()).client(svc.url, grant.ScopeRead)
}

func coldObjectRead(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	shas := h.cp.blobShas()
	var out []measurement
	for i := range reps {
		svc := h.service(ctx, server.CompactionConfig{}, false)
		c := h.reader(svc)
		t := timer{h: h}
		t.begin()
		_, err := c.Object(ctx, shas[(i*7919)%len(shas)])
		m := t.end()
		svc.stop()
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func warmObjectRead(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	all := h.cp.blobShas()
	shas := all[:min(200, len(all))]
	svc := h.service(ctx, server.CompactionConfig{}, false)
	defer svc.stop()
	c := h.reader(svc)
	for _, s := range shas {
		if _, err := c.Object(ctx, s); err != nil {
			return nil, err
		}
	}
	var out []measurement
	for i := range reps {
		t := timer{h: h}
		t.begin()
		_, err := c.Object(ctx, shas[i%len(shas)])
		out = append(out, t.end())
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func largeBlobStream(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	svc := h.service(ctx, server.CompactionConfig{}, false)
	defer svc.stop()
	c := h.reader(svc)
	var out []measurement
	for range reps {
		t := timer{h: h}
		t.begin()
		n, rc, err := c.OpenBlob(ctx, h.blobSHA)
		if err != nil {
			return nil, err
		}
		got, err := io.Copy(io.Discard, rc)
		rc.Close()
		m := t.end()
		if err != nil || got != n || got != int64(len(h.blob)) {
			return nil, fmt.Errorf("blob stream read %d of %d bytes: %v", got, n, err)
		}
		out = append(out, m)
	}
	return out, nil
}

const (
	mountBulkEntries = 30000
	mountAheadFiles  = 4096
	mountAheadBytes  = 8 << 20
)

func coldMount(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	var out []measurement
	for i := range reps {
		svc := h.service(ctx, server.CompactionConfig{}, false)
		node, err := h.nodeFor(ctx, svc, h.repoText(), fmt.Sprintf("ws-mount-%d", i))
		if err != nil {
			svc.stop()
			return nil, err
		}
		t := timer{h: h}
		t.begin()
		err = mount(ctx, node, h.cp.tip)
		m := t.end()
		svc.stop()
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func mount(ctx context.Context, c *client.Client, commit string) error {
	cm, err := c.Commit(ctx, commit)
	if err != nil {
		return err
	}
	ts, err := c.Trees(ctx, cm.Tree, mountBulkEntries)
	if err != nil {
		return err
	}
	var batch []string
	var bytes int64
	for _, t := range ts.Trees {
		for _, e := range t.Entries {
			if e.Mode != "100644" || len(batch) >= mountAheadFiles || bytes+e.Size > mountAheadBytes {
				continue
			}
			batch = append(batch, e.SHA)
			bytes += e.Size
		}
	}
	got, err := c.Blobs(ctx, batch)
	if err == nil && len(got) != len(batch) {
		err = fmt.Errorf("blob read-ahead returned %d of %d blobs", len(got), len(batch))
	}
	return err
}

func historyResume(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	var out []measurement
	for i := range reps {
		svc := h.service(ctx, server.CompactionConfig{}, false)
		node, err := h.nodeFor(ctx, svc, h.repoText(), fmt.Sprintf("ws-resume-%d", i))
		if err != nil {
			svc.stop()
			return nil, err
		}
		t := timer{h: h}
		t.begin()
		walk, err := node.CommitWalk(ctx, h.cp.tip, 1000)
		if err == nil {
			_, err = node.TreeIndex(ctx, h.cp.rootTree(), 256<<20)
		}
		m := t.end()
		svc.stop()
		if err != nil {
			return nil, err
		}
		if len(walk) != min(len(h.cp.commits), 1000) {
			return nil, fmt.Errorf("commit walk returned %d of %d commits", len(walk), min(len(h.cp.commits), 1000))
		}
		out = append(out, m)
	}
	return out, nil
}

func objectsOf(objs []gitpack.Object) []client.Object {
	out := make([]client.Object, len(objs))
	for i, o := range objs {
		out[i] = client.Object{Type: o.Type.String(), Data: o.Data}
	}
	return out
}

func (h *harness) mutate(c *corpus, n, salt int) {
	for k := range n {
		path := c.files[(salt*31+k*977)%len(c.files)]
		c.setFile(path, []byte(fmt.Sprintf("changed %d %d\n", salt, k)))
	}
}

func incrementalSnapshot(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	svc := h.service(ctx, server.CompactionConfig{}, false)
	defer svc.stop()
	node, err := h.nodeFor(ctx, svc, h.repoText(), "ws-snapshot")
	if err != nil {
		return nil, err
	}
	c := h.cp.clone()
	parent := h.cp.tip
	var gen int64
	var out []measurement
	for i := range reps {
		h.mutate(c, 3, i+1)
		parent = c.commit(parent, fmt.Sprintf("snapshot %d", i))
		objs := objectsOf(c.take())
		t := timer{h: h}
		t.begin()
		_, err := node.PutObjects(ctx, objs)
		if err == nil {
			var r api.Ref
			r, err = node.SwapRef(ctx, "snapshot", gen, parent)
			gen = r.Generation
		}
		m := t.end()
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

const landBatch = 16

func batchedLands(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	svc := h.service(ctx, server.CompactionConfig{}, false)
	defer svc.stop()
	sg := h.signerFor(h.repoText())
	node, err := h.nodeFor(ctx, svc, h.repoText(), "ws-lands")
	if err != nil {
		return nil, err
	}
	merge := sg.client(svc.url, grant.ScopeMerge)
	model := h.cp.clone()
	var out []measurement
	for rep := range reps {
		tipRef, err := merge.Ref(ctx, "main")
		if err != nil {
			return nil, err
		}
		tip := tipRef.Commit
		var heads []string
		for i := range landBatch {
			next := model.clone()
			next.setFile(model.files[(rep*landBatch+i)%len(model.files)], []byte(fmt.Sprintf("land %d %d\n", rep, i)))
			heads = append(heads, next.commit(tip, fmt.Sprintf("land %d.%d", rep, i)))
			if _, err := node.PutObjects(ctx, objectsOf(next.take())); err != nil {
				return nil, err
			}
		}
		t := timer{h: h}
		t.begin()
		var wg sync.WaitGroup
		errs := make([]error, landBatch)
		for i := range landBatch {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, errs[i] = merge.Land(ctx, h.repoText(), api.LandRequest{ID: fmt.Sprintf("baseline-land-%d-%d", rep, i), Ref: "main", Base: tip, Head: heads[i]})
			}()
		}
		wg.Wait()
		m := t.end()
		for _, err := range errs {
			if err != nil {
				return nil, err
			}
		}
		for i := range landBatch {
			model.setFile(model.files[(rep*landBatch+i)%len(model.files)], []byte(fmt.Sprintf("land %d %d\n", rep, i)))
		}
		model.take()
		out = append(out, m)
	}
	return out, nil
}

func (h *harness) smallRepo(ctx context.Context, svc *service, name string, extra, pushes int, viaImport bool) (string, error) {
	path, err := h.newRepo(ctx, svc, name)
	if err != nil {
		return "", err
	}
	text := "native:" + path
	node, err := h.nodeFor(ctx, svc, text, "ws-"+name)
	if err != nil {
		return "", err
	}
	var gen int64
	parent := ""
	for i := range pushes {
		blob := []byte(fmt.Sprintf("%s %d\n", name, i))
		if extra > 0 && i == 0 {
			blob = bytes.Repeat([]byte("x"), extra)
		}
		blobSHA := gitpack.Hash(gitpack.Blob, blob)
		tree := append([]byte("100644 f\x00"), blobSHA[:]...)
		treeSHA := gitpack.Hash(gitpack.Tree, tree)
		msg := fmt.Sprintf("tree %s\n", treeSHA)
		if parent != "" {
			msg += "parent " + parent + "\n"
		}
		msg += fmt.Sprintf("author B <b@example.com> %d +0000\ncommitter B <b@example.com> %d +0000\n\n%d\n", 1600000000+i, 1600000000+i, i)
		commit := gitpack.Hash(gitpack.Commit, []byte(msg))
		objs := []gitpack.Object{{Type: gitpack.Blob, Data: blob}, {Type: gitpack.Tree, Data: tree}, {Type: gitpack.Commit, Data: []byte(msg)}}
		if viaImport {
			pack, idx, _ := gitpack.Build(objs)
			sum := sha256.Sum256(pack)
			if err := h.signerFor(text).client(svc.url, grant.ScopeImport).ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack); err != nil {
				return "", err
			}
			parent = commit.String()
			continue
		}
		if _, err := node.PutObjects(ctx, objectsOf(objs)); err != nil {
			return "", err
		}
		r, err := node.SwapRef(ctx, "work", gen, commit.String())
		if err != nil {
			return "", err
		}
		gen, parent = r.Generation, commit.String()
	}
	if viaImport {
		if _, err := h.signerFor(text).client(svc.url, grant.ScopeMerge).SwapRef(ctx, "work", 0, parent); err != nil {
			return "", err
		}
	}
	return path, nil
}

func (f baselineFlags) maintenance() server.CompactionConfig {
	return server.CompactionConfig{Interval: cmp.Or(f.maintainEvery, 2*time.Millisecond), Grace: time.Millisecond}
}

func compactionBacklog(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	var out []measurement
	for i := range reps {
		m, err := backlogRep(ctx, h.f, i)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

const (
	backlogPacksTarget = 2
	backlogTimeout     = time.Minute
	backlogPoll        = 5 * time.Millisecond
)

func packFiles(ctx context.Context, h *harness) (int, error) {
	var n int
	after := ""
	for {
		keys, err := h.counts.Store.List(ctx, "", after, 1000)
		if err != nil {
			return 0, err
		}
		for _, k := range keys {
			if strings.HasSuffix(k, ".pack") {
				n++
			}
		}
		if len(keys) < 1000 {
			return n, nil
		}
		after = keys[len(keys)-1]
	}
}

func backlogRep(ctx context.Context, f baselineFlags, i int) (measurement, error) {
	ih, cleanup, err := newHarness(ctx, f)
	if err != nil {
		return measurement{}, err
	}
	defer cleanup()
	quiet := ih.service(ctx, server.CompactionConfig{}, false)
	_, err = ih.smallRepo(ctx, quiet, fmt.Sprintf("backlog%d", i), 0, f.smallPushes, true)
	quiet.stop()
	if err != nil {
		return measurement{}, err
	}
	before, err := packFiles(ctx, ih)
	if err != nil {
		return measurement{}, err
	}
	if before <= backlogPacksTarget {
		return measurement{}, fmt.Errorf("the backlog holds %d packs, want more than %d", before, backlogPacksTarget)
	}
	wait := backlogTimeout
	if f.backlogWait > 0 {
		wait = f.backlogWait
	}
	target := backlogPacksTarget
	if f.backlogTarget != nil {
		target = *f.backlogTarget
	}
	t := timer{h: ih}
	deadline := time.Now().Add(wait)
	t.begin()
	svc := ih.service(ctx, f.maintenance(), true)
	defer svc.stop()
	for {
		if err := ctx.Err(); err != nil {
			return measurement{}, err
		}
		n, err := packFiles(ctx, ih)
		if err != nil {
			return measurement{}, err
		}
		if time.Now().After(deadline) {
			return measurement{}, fmt.Errorf("maintenance left %d of %d packs after %v", n, before, wait)
		}
		if n <= target {
			return t.end(), nil
		}
		time.Sleep(backlogPoll)
	}
}

func repoDelete(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	var out []measurement
	for i := range reps {
		ih, cleanup, err := newHarness(ctx, h.f)
		if err != nil {
			return nil, err
		}
		m, err := deleteRep(ctx, ih, i)
		cleanup()
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func repoDeleteSharedBucket(ctx context.Context, h *harness, reps int) ([]measurement, error) {
	ih, cleanup, err := newHarness(ctx, h.f)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	if _, err := ih.setup(ctx); err != nil {
		return nil, err
	}
	ballast := ih.service(ctx, server.CompactionConfig{}, false)
	_, err = ih.smallRepo(ctx, ballast, "ballast", 0, h.f.ballast, false)
	ballast.stop()
	if err != nil {
		return nil, err
	}
	var out []measurement
	for i := range reps {
		m, err := deleteRep(ctx, ih, i)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func deleteRep(ctx context.Context, h *harness, i int) (measurement, error) {
	svc := h.service(ctx, h.f.maintenance(), true)
	defer svc.stop()
	path, err := h.smallRepo(ctx, svc, fmt.Sprintf("delete%d", i), 2<<20, h.f.smallPushes, false)
	if err != nil {
		return measurement{}, err
	}
	op := h.signerFor("").client(svc.url, grant.ScopeOperator)
	t := timer{h: h}
	t.begin()
	for {
		if err := ctx.Err(); err != nil {
			return measurement{}, err
		}
		done, err := op.DeleteRepo(ctx, path)
		if err != nil {
			return measurement{}, err
		}
		if done {
			return t.end(), nil
		}
		time.Sleep(time.Millisecond)
	}
}
