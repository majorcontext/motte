package store_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type pushed struct{ objs []gitpack.Object }

func (p *pushed) add(t gitpack.Type, data []byte) gitpack.SHA {
	p.objs = append(p.objs, gitpack.Object{Type: t, Data: data})
	return gitpack.Hash(t, data)
}

// tree adds a tree of pairs of "mode name" and a SHA.
func (p *pushed) tree(pairs ...any) gitpack.SHA {
	var b []byte
	for i := 0; i < len(pairs); i += 2 {
		sha := pairs[i+1].(gitpack.SHA)
		b = append(append(append(b, pairs[i].(string)...), 0), sha[:]...)
	}
	return p.add(gitpack.Tree, b)
}

func (p *pushed) commit(tree gitpack.SHA, parents ...gitpack.SHA) gitpack.SHA {
	text := fmt.Appendf(nil, "tree %s\n", tree)
	for _, sha := range parents {
		text = fmt.Appendf(text, "parent %s\n", sha)
	}
	return p.add(gitpack.Commit, append(text, "author a <a> 0 +0000\ncommitter a <a> 0 +0000\n\nm\n"...))
}

func TestAPushAddsNoRefusedNameAndKeepsTheOldOnes(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var old pushed
	blob := old.add(gitpack.Blob, []byte("b"))
	other := old.add(gitpack.Blob, []byte("c"))
	conf := old.tree("100644 config", blob)
	sub := old.tree("40000 .git", conf, "100644 a", blob)
	root := old.tree("40000 sub", sub, "100644 z", blob)
	base := old.commit(root)
	padded := old.commit(old.tree("0100644 .jj", blob, "100644 a", blob))
	if _, err := w.svc.PutObjects(t.Context(), repo, old.objs); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		push func(p *pushed)
		want string
	}{
		"a new name":          {func(p *pushed) { p.commit(p.tree("40000 d", p.tree("100644 .GIT", blob))) }, "d/.GIT"},
		"a name of no file":   {func(p *pushed) { p.commit(p.tree("100644 ..", blob), base) }, ".."},
		"a tree of no commit": {func(p *pushed) { p.tree("100644 .git", blob) }, ".git"},
		"an old mode in its short form": {func(p *pushed) {
			p.commit(p.tree("100644 .jj", blob, "100644 a", other), padded)
		}, ""},
		"a name under many equal parents": {func(p *pushed) {
			dir := p.tree("100644 .git", other)
			for range 60 {
				dir = p.tree("40000 d", dir)
			}
			p.commit(dir, slices.Repeat([]gitpack.SHA{base}, 100_000)...)
		}, strings.Repeat("d/", 60) + ".git"},
		"a long name": {func(p *pushed) {
			p.commit(p.tree("40000 "+strings.Repeat("d", 70_000), p.tree("100644 .git", blob)))
		}, "..." + strings.Repeat("d", gitpack.MaxShownPath-1) + "/.git"},
		"the old tree again": {func(p *pushed) { p.objs = append(p.objs, old.objs...); p.commit(root, base) }, ""},
		"work beside the old entry": {func(p *pushed) {
			one := p.commit(p.tree("40000 sub", p.tree("40000 .git", conf, "100644 a", other), "100644 z", blob), base)
			p.commit(p.tree("40000 sub", p.tree("40000 .git", conf, "100644 a", other, "100644 b", blob), "100644 z", blob), one)
		}, ""},
		"a change of the old entry": {func(p *pushed) {
			p.commit(p.tree("40000 sub", p.tree("40000 .git", p.tree("100644 config", other), "100644 a", blob), "100644 z", blob), base)
		}, "sub/.git"},
		"the old entry at a new place": {func(p *pushed) {
			p.commit(p.tree("40000 new", p.tree("40000 .git", conf, "100644 moved", other), "40000 sub", sub, "100644 z", blob), base)
		}, "new/.git"},
	} {
		var p pushed
		c.push(&p)
		pack, _, _ := gitpack.Build(p.objs)
		most := int64(0)
		err := w.svc.ReceivePack(t.Context(), repo, pack, func(n int64) error { most = max(most, n); return nil })
		var named *store.NameError
		if c.want == "" && err != nil || c.want != "" && (!errors.As(err, &named) || named.Path != c.want) {
			t.Errorf("%s = %v, want a refusal of %q", name, err, c.want)
		}
		if looks := name != "the old tree again"; (most >= 16<<20) != looks {
			t.Errorf("%s reserved %d bytes, want 16 MiB more for a comparison = %v", name, most, looks)
		}
	}
}
