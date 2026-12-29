package gitinterop

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go.majorcontext.com/motte/internal/server/servertest"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
)

func bigText(n int, tail string) string {
	return strings.Repeat("line of filler text for deltas\n", n) + tail
}

func gitCloneFetchAndPush(t *testing.T, on servertest.Backend) {
	g := servertest.NewGitEnvOn(t, on)
	read, write := g.ReadToken(g.Text), g.WriteGrant(t, g.Text)
	reader, writer := tracedClone(g, read), g.Clone(write)
	random := make([]byte, 3<<20)
	rand.Read(random)
	g.Commit(writer, "big.txt", string(random)+"one\n")
	g.Git(writer, true, "push", "-q", "origin", "HEAD:main")
	g.Commit(writer, "big.txt", bigText(2000, "two\n"))
	g.Git(writer, true, "push", "-q", "origin", "HEAD:refs/heads/feature/x")
	g.Git(reader, true, "fetch", "-q", "origin")
	if got := g.Git(reader, true, "show", "origin/feature/x:big.txt"); !strings.HasSuffix(got, "two") {
		t.Errorf("fetched branch content ends %q", got[len(got)-10:])
	}
	checkFetchSpans(t, g.Trace)
}

func gitAnnotatedTags(t *testing.T, on servertest.Backend) {
	g := servertest.NewGitEnvOn(t, on)
	writer, reader := g.Clone(g.WriteGrant(t, g.Text)), g.Clone(g.ReadToken(g.Text))
	g.Commit(writer, "t.txt", "t")
	g.Git(writer, true, "tag", "-a", "-m", "release", "v1")
	g.Git(writer, true, "push", "-q", "origin", "v1")
	g.Git(reader, true, "fetch", "-q", "--tags", "origin")
	if got := g.Git(reader, true, "rev-parse", "v1^{commit}"); got != g.Head(writer) {
		t.Errorf("tag v1 peels to %s", got)
	}
	g.Git(reader, true, "fsck", "--strict")
}

func gitPushRules(t *testing.T, on servertest.Backend) {
	g := servertest.NewGitEnvOn(t, on)
	write := g.WriteGrant(t, g.Text)
	a, b := g.Clone(write), g.Clone(write)
	g.Commit(a, "a.txt", "a")
	g.Git(a, true, "push", "-q", "origin", "HEAD:main")
	g.Commit(b, "b.txt", "b")
	g.Git(b, false, "push", "-q", "origin", "HEAD:main")
	g.Git(b, true, "push", "-q", "--force", "origin", "HEAD:main")
	head := g.Head(b)
	if got := g.Git(a, true, "ls-remote", "origin", "refs/heads/main"); !strings.HasPrefix(got, head) {
		t.Errorf("after the force push main = %q, want %s", got, head)
	}
	g.Git(b, true, "push", "-q", "origin", "HEAD:refs/heads/gone")
	g.Git(b, true, "push", "-q", "origin", ":gone")
	if got := g.Git(a, true, "ls-remote", "origin", "refs/heads/gone"); got != "" {
		t.Errorf("deleted branch is listed: %q", got)
	}
}

func gitRefusedPushesAreReported(t *testing.T, on servertest.Backend) {
	g := servertest.NewGitEnvOn(t, on)
	write := g.WriteGrant(t, g.Text)
	head := g.Head(g.Clone(write))
	line := fmt.Sprintf("%s %s refs/heads/main\x00report-status\n", strings.Repeat("1", 40), head)
	if reply := g.RawPush(write, line, emptyPack()); !strings.Contains(reply, "ng refs/heads/main stale info") {
		t.Errorf("stale old value reply = %q", reply)
	}
	thin := fmt.Sprintf("%s %s refs/heads/thin\x00report-status\n", strings.Repeat("0", 40), head)
	reply := g.RawPush(write, thin, thinPackOnAbsentBase())
	if !strings.Contains(reply, "unpack invalid pack") || !strings.Contains(reply, "ng refs/heads/thin unpacker error") {
		t.Errorf("thin pack on an absent base reply = %q", reply)
	}
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("b")}
	name := gitpack.Hash(blob.Type, blob.Data)
	tree := gitpack.Object{Type: gitpack.Tree, Data: append([]byte("100644 .Git\x00"), name[:]...)}
	commit := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nauthor a <a> 0 +0000\ncommitter a <a> 0 +0000\n\nm\n", gitpack.Hash(tree.Type, tree.Data))}
	pack, _, names := gitpack.Build([]gitpack.Object{blob, tree, commit})
	line = fmt.Sprintf("%s %s refs/heads/name\x00report-status\n", strings.Repeat("0", 40), names[2])
	reply = g.RawPush(write, line, string(pack))
	if !strings.Contains(reply, `the name of ".Git" is not allowed in a tree`) || !strings.Contains(reply, "import route") || !strings.Contains(reply, "ng refs/heads/name unpacker error") {
		t.Errorf("a push of a refused name reply = %q", reply)
	}
}

func emptyPack() string {
	head := "PACK\x00\x00\x00\x02\x00\x00\x00\x00"
	sum := sha1.Sum([]byte(head))
	return head + string(sum[:])
}

// thinPackOnAbsentBase is a pack of one ref delta on a base that no repository holds.
func thinPackOnAbsentBase() string {
	var z bytes.Buffer
	zw := zlib.NewWriter(&z)
	_, _ = zw.Write([]byte{5, 3, 3, 'a', 'b', 'c'})
	_ = zw.Close()
	head := "PACK\x00\x00\x00\x02\x00\x00\x00\x01" + string([]byte{0x76}) + strings.Repeat("\x09", 20) + z.String()
	sum := sha1.Sum([]byte(head))
	return head + string(sum[:])
}

func gitAuthorization(t *testing.T, on servertest.Backend) {
	g := servertest.NewGitEnvOn(t, on)
	refs := g.URL + "/git/native/" + g.Path + ".git/info/refs?service=git-upload-pack"
	resp, err := http.Get(refs)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 401 || !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Basic") {
		t.Errorf("no grant: %d %q, want 401 with a Basic challenge", resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
	}
	post, err := http.NewRequest("POST", g.Remote(g.Path, g.ReadToken(g.Text))+"/git-upload-pack", strings.NewReader("0014command=ls-refs\n00010000"))
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := http.DefaultClient.Do(post); err != nil || resp.StatusCode != 400 {
		t.Errorf("upload-pack without protocol v2: %v, %v, want 400", resp, err)
	}
	scratch := t.TempDir()
	g.Git(scratch, false, "clone", "-q", g.URL+"/git/native/"+g.Path+".git", filepath.Join(scratch, "x"))
	reader := g.Clone(g.ReadToken(g.Text))
	g.Commit(reader, "r.txt", "r")
	g.Git(reader, false, "push", "-q", "origin", "HEAD:main")
	g.Git(scratch, false, "clone", "-q", g.Remote(g.Path, g.ReadToken("native:repo_other")), filepath.Join(scratch, "y"))
	bearer := g.Clone("", "-c", "http.extraHeader=Authorization: Bearer "+g.ReadToken(g.Text))
	g.Head(bearer)
	g.Git(scratch, false, "ls-remote", g.Remote("repo_missing", g.WriteGrant(t, "native:repo_missing")))
}

func gitPartialClone(t *testing.T, on servertest.Backend) {
	g := servertest.NewGitEnvOn(t, on)
	write := g.WriteGrant(t, g.Text)
	w := g.Clone(write)
	g.Commit(w, "doc.txt", "lazy content\n")
	g.Git(w, true, "push", "-q", "origin", "HEAD:main")
	p := g.Clone(write, "--filter=blob:none", "--no-checkout")
	if missing := g.Git(p, true, "rev-list", "--objects", "--missing=print", "HEAD"); !strings.Contains(missing, "?") {
		t.Errorf("a blob:none clone holds every blob: %q", missing)
	}
	if got := g.Git(p, true, "show", "HEAD:doc.txt"); got != "lazy content" {
		t.Errorf("lazy blob = %q", got)
	}
	scratch := t.TempDir()
	g.Git(scratch, false, "clone", "-q", "--filter=tree:0", g.Remote(g.Path, write), filepath.Join(scratch, "x"))
}

func gitServesAnImportedPack(t *testing.T, on servertest.Backend) {
	g := servertest.NewGitEnvOn(t, on)
	ctx := context.Background()
	blob := []byte("imported\n")
	blobSHA := gitpack.Hash(gitpack.Blob, blob)
	tree := append([]byte("100644 imp.txt\x00"), blobSHA[:]...)
	treeSHA := gitpack.Hash(gitpack.Tree, tree)
	who := "a <a@example.com> 1 +0000"
	commit := []byte(fmt.Sprintf("tree %s\nauthor %s\ncommitter %s\n\nimported\n", treeSHA, who, who))
	main, err := g.Client(g.ReadToken(g.Text)).Ref(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	pack, idx, _ := gitpack.Build([]gitpack.Object{{Type: gitpack.Blob, Data: blob}, {Type: gitpack.Tree, Data: tree}, {Type: gitpack.Commit, Data: commit}})
	sum := sha256.Sum256(pack)
	if err := g.Client(g.ImportToken(g.Text)).ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Client(g.OperatorToken()).Claim(ctx, "ws1", api.ClaimRequest{Epoch: 1, Owner: "o1", Repo: g.Text}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Client(g.NodeGrant(t, "ws1", 1, g.Text)).SwapRef(ctx, "main", main.Generation, gitpack.Hash(gitpack.Commit, commit).String()); err != nil {
		t.Fatal(err)
	}
	dir := g.Clone(g.ReadToken(g.Text))
	if got, err := os.ReadFile(filepath.Join(dir, "imp.txt")); err != nil || string(got) != "imported\n" {
		t.Errorf("imported file = %q, %v", got, err)
	}
}

func TestGitOnNativeLayers(t *testing.T) {
	t.Parallel()
	for name, fn := range map[string]func(*testing.T, servertest.Backend){
		"clone fetch push": gitCloneFetchAndPush,
		"partial clone":    gitPartialClone,
		"tags":             gitAnnotatedTags,
		"land":             landedCommitsAreValidForGit,
		"metrics":          gitNativeMetrics,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fn(t, servertest.Native)
		})
	}
}

func gitNativeMetrics(t *testing.T, on servertest.Backend) {
	g := servertest.NewGitEnvOn(t, on)
	writer := g.Clone(g.WriteGrant(t, g.Text))
	g.Commit(writer, "a.txt", "a\n")
	g.Git(writer, true, "push", "-q", "origin", "HEAD:main")
	g.Clone(g.ReadToken(g.Text))
	resp, err := http.Get(g.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	text, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for re, n := range map[string]int{`motte_native_writes_total\{repo="[^"]+"\} [1-9]\d*`: 1, `motte_native_copy_objects_total [1-9]\d*`: 1, `motte_native_record_reads_total\{source="(ahead|body)"\} \d+`: 2,
		`motte_native_corruption_detections_total\{repo="[^"]+"\} 0`: 1, `motte_native_write_fallbacks_total\{reason="(objects|budget|load|cap)",repo="[^"]+"\} 0`: 4, `motte_native_tail_bytes\{repo="[^"]+"\} \d+`: 1} {
		if got := len(regexp.MustCompile(`(?m)^`+re+`$`).FindAll(text, -1)); got != n {
			t.Errorf("metrics have %d lines %s, want %d", got, re, n)
		}
	}
}

func TestGitOnBothBackends(t *testing.T) {
	t.Parallel()
	servertest.OnBothBackends(t, map[string]func(*testing.T, servertest.Backend){
		"clone fetch push": gitCloneFetchAndPush,
		"push rules":       gitPushRules,
		"tags":             gitAnnotatedTags,
		"refused pushes":   gitRefusedPushesAreReported,
		"authorization":    gitAuthorization,
		"partial clone":    gitPartialClone,
		"imported pack":    gitServesAnImportedPack,
	})
}
