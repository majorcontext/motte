package homemoves_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

// TestManyRefsMoveThereAndBack takes more refs than one request may name, each on its own commit, to a closed copy and back
// again. It does not cover a first move of so many refs: that one writes each ref on its own and takes minutes.
func TestManyRefsMoveThereAndBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	file := filepath.Join(t.TempDir(), "near.db")
	st, err := sqlite.Open(ctx, file)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	r := rig{hometest.NewOn(t, testserver.WithMeta(st))}
	const many = 4097
	objs, tip := hometest.CommitOn("many")
	root := string(objs[2].Data)
	added := map[string]string{}
	for i := range many {
		c := gitpack.Object{Type: gitpack.Commit, Data: []byte(fmt.Sprint(root, i))}
		objs = append(objs, c)
		added[fmt.Sprint("b", i)] = gitpack.Hash(c.Type, c.Data).String()
	}
	r.Push(objs, "topic", tip)
	r.left(objs)
	r.back(2)
	want := map[string]string{"topic": tip}
	main, err := r.Reader().Ref(ctx, "main")
	r.must(err)
	want["main"] = main.Commit

	db, err := sql.Open("sqlite", file)
	r.must(err)
	defer func() { _ = db.Close() }()
	text, _ := json.Marshal(added)
	_, err = db.ExecContext(ctx, `INSERT INTO refs (repo, name, commit_sha, generation, updated_at) SELECT ?, key, value, 1000 + id, 0 FROM json_each(?)`, hometest.Repo, string(text))
	r.must(err)
	maps.Copy(want, added)

	r.permit(r.startAgain())
	for done := false; !done; {
		got, err := r.Operator().PassHomeMove(ctx, hometest.Path, api.PassHomeMove{})
		if r.must(err); got.Refs != len(want) {
			t.Fatalf("pass = %+v, want %d refs", got, len(want))
		}
		done = got.Complete
	}
	r.must(r.switchAgain(api.RefRules{}), r.Operator().OpenHomeMove(ctx, hometest.Path))
	same := func(where string, c *client.Client) {
		t.Helper()
		refs, err := c.Refs(ctx)
		got := map[string]string{}
		for _, ref := range refs {
			got[ref.Name] = ref.Commit
		}
		if err != nil || !maps.Equal(got, want) {
			t.Errorf("%s has %d refs, %v, want the %d of the move", where, len(got), err, len(want))
		}
	}
	same("the home", client.New(r.Home.URL, client.StaticGrant(r.Home.ReadGrant(t, hometest.Repo)), hometest.Patient))
	r.returned(len(want))
	extra, last := hometest.CommitOn("extra", tip)
	r.Push(extra, "extra", last)
	want["extra"] = last
	r.back(len(want))
	same("the server after the way back", r.Reader())
}
