package homemoves_test

import (
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

func (r rig) openFile(file string) meta.Store {
	r.T.Helper()
	st, err := sqlite.Open(r.T.Context(), file)
	r.must(err)
	r.T.Cleanup(func() { _ = st.Close() })
	return st
}

// startOn starts a server on st and a copy of the objects of from.
func (r rig) startOn(st meta.Store, from bucket.Store, opts ...testserver.Option) *testserver.Server {
	r.T.Helper()
	ctx := r.T.Context()
	s := testserver.Start(r.T, append([]testserver.Option{testserver.WithMeta(st), testserver.WithNow(r.Now)}, opts...)...)
	names, err := from.List(ctx, "", "", 1000)
	r.must(err)
	for _, name := range names {
		data, err := from.Get(ctx, name)
		r.must(err)
		_, err = testhook.Of(s).Bucket.Create(ctx, name, data)
		r.must(err)
	}
	return s
}

func (r rig) startHome(st meta.Store, from bucket.Store) {
	r.T.Helper()
	r.Home = r.startOn(st, from, testserver.WithAudience(r.Front), testserver.WithDeviceKeys(&devicekey.Verifier{Now: r.Now, Keys: st}))
}

// TestAHomeComesBackFromABackup restores the home from a copy of its database, and of its objects made after that. What
// people wrote after the backup is gone there and must come back from this server, which remembers that it sent it and does
// not start again. A home of an older release takes a pack without its parents and does not say so. The release can also go
// back with the restore, or a replica of the older one can answer.
func TestAHomeComesBackFromABackup(t *testing.T) {
	t.Parallel()
	for _, older := range [][2]bool{{false, false}, {true, true}, {false, true}} {
		t.Run(fmt.Sprintf("older home before %v and after %v", older[0], older[1]), func(t *testing.T) {
			t.Parallel()
			restoreHome(t, older[0], older[1])
		})
	}
}

func restoreHome(t *testing.T, before, after bool) {
	ctx := t.Context()
	r := newGuardedRig(t)
	release := func(older bool) {
		if !older {
			r.Set(nil)
			return
		}
		r.Set(func(w http.ResponseWriter, q *http.Request) bool {
			id, pack := strings.CutPrefix(q.URL.Path, "/v1/vcs/packs/")
			if pack {
				var req api.ImportPackRequest
				_ = json.NewDecoder(q.Body).Decode(&req)
				idx, _ := base64.StdEncoding.DecodeString(req.Index)
				data, _ := base64.StdEncoding.DecodeString(req.Pack)
				if err := client.New(r.Home.URL, client.StaticGrant(r.Home.ImportGrant(t, hometest.Repo)), hometest.Patient).ImportPack(q.Context(), id, idx, data); err != nil {
					t.Error(err)
				}
				w.WriteHeader(http.StatusNoContent)
			}
			return pack
		})
	}
	release(before)
	file := filepath.Join(t.TempDir(), "home.db")
	r.startHome(r.openFile(file), testhook.Of(r.Home).Bucket)
	east := r.homeOperator()
	_, err := east.CreateKey(ctx, api.CreateKeyRequest{Principal: "west", PublicKey: base64.StdEncoding.EncodeToString(r.Key.Key.Public().Raw()), Class: "server", Scopes: []string{"read", "write"}, Repos: []string{hometest.Repo}})
	r.must(east.PutRepo(ctx, hometest.Path, api.PutRepoRequest{Name: "n", Owner: "o"}), err)
	node := r.Node(1)
	push := func(ref, content string, parents ...string) (string, []string) {
		t.Helper()
		cur, _ := r.Reader().Ref(ctx, ref)
		names := r.Store(node, content, parents...)
		_, err := node.SwapRef(ctx, ref, cur.Generation, names[2])
		r.must(err)
		return names[2], names
	}
	main, _ := push("main", "main 1", r.AtHome("main").Commit)
	topic, _ := push("topic", "topic 1", main)
	moved, _ := push("moved", "moved 1", main)
	again, _ := push("again", "again 1", main)

	saved := filepath.Join(t.TempDir(), "backup.db")
	db, err := sql.Open("sqlite", file)
	r.must(err)
	_, err = db.ExecContext(ctx, `VACUUM INTO ?`, saved)
	r.must(err, db.Close())
	newMain, lost := push("main", "main 2", main)
	newTopic, more := push("topic", "topic 2", topic)
	branch, last := push("branch", "branch 1", newTopic)
	lost = append(append(lost, more...), last...)
	objects := testhook.Of(r.Home).Bucket
	guards, rules := api.HomeGuards{Forward: []string{"main"}, Fixed: []string{"topic", "moved", "again"}}, []string{"main"}
	r.must(r.Operator().SetHomeGuards(ctx, hometest.Path, guards))
	r.At("topic", newTopic)

	r.startHome(r.openFile(saved), objects)
	release(after)
	east = r.homeOperator()
	r.must(east.SetProtectedRefs(ctx, hometest.Repo, rules), east.SetFixedRefs(ctx, hometest.Repo, []string{"topic"}))
	for _, name := range lost {
		if r.homeHas(name) {
			t.Fatalf("the restored home has %s of the time after the backup", name)
		}
	}
	_, err = r.Reader().Ref(ctx, "main")
	hometest.FailsWith(t, err, 409, api.CodeHomeRefRewritten, map[string]string{"reason": "not_descended", "from": newMain, "to": main})
	_, err = r.Reader().Ref(ctx, "topic")
	hometest.FailsWith(t, err, 409, api.CodeHomeRefChanged, map[string]string{"reason": "fixed", "from": newTopic, "to": topic})
	tips, err := testhook.Of(r.Near).Meta.HomeTips(ctx, hometest.Repo)
	r.must(err)
	want := map[string]string{"main": newMain, "topic": newTopic, "branch": branch, "moved": moved, "again": again}
	for _, tip := range tips {
		if tip.Commit != want[tip.Name] {
			t.Errorf("recorded tip = %+v, want %s", tip, want[tip.Name])
		}
	}
	r.must(r.Operator().SetHomeGuards(ctx, hometest.Path, api.HomeGuards{Forward: []string{}, Fixed: []string{}}),
		east.SetProtectedRefs(ctx, hometest.Repo, []string{}), east.SetFixedRefs(ctx, hometest.Repo, []string{}))
	r.At("topic", topic)
	push("child", "child 1", branch)
	for _, name := range append(append([]string{newTopic, branch}, more...), last...) {
		if !r.homeHas(name) {
			t.Fatalf("the home took a push and lacks %s, which its commit reaches", name)
		}
	}
	// People changed these two fixed refs on purpose, and this server never accepted that.
	want["moved"], want["again"] = newMain, newMain
	for _, ref := range []string{"branch", "topic", "main", "moved", "again"} {
		cur, _ := r.Reader().Ref(ctx, ref)
		_, err := node.SwapRef(ctx, ref, cur.Generation, want[ref])
		if after && err != nil {
			_, err = node.SwapRef(ctx, ref, cur.Generation, want[ref])
		}
		r.must(err)
		r.At(ref, want[ref])
	}
	r.must(east.SetProtectedRefs(ctx, hometest.Repo, rules), east.SetFixedRefs(ctx, hometest.Repo, []string{"topic"}), r.Operator().SetHomeGuards(ctx, hometest.Path, guards))
	for _, changed := range [][2]string{{"again", again}, {"moved", moved}} {
		ref, from := changed[0], changed[1]
		r.Refused(ref, api.CodeHomeRefChanged, "fixed", from, newMain, ref)
		r.must(r.Operator().AcceptHomeRef(ctx, hometest.Path, api.AcceptHomeRef{Ref: ref, From: from, To: newMain}))
	}
	_, err = r.Reader().Refs(ctx)
	r.must(err)
	r.At("main", newMain)
	r.At("topic", newTopic)
	for _, name := range lost {
		if !r.homeHas(name) {
			t.Errorf("the home lacks %s after the pushes", name)
		}
	}
}
