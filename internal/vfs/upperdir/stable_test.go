package upperdir

import (
	"io/fs"
	"reflect"
	"testing"
	"time"
)

// mutating changes the change time of the file that Scan reads attributes of, after its lstat and before
// its attribute read: at the first read, or at every one.
type mutating struct {
	*MemFS
	every bool
	calls int
}

type mutDir struct {
	Dir
	m    *mutating
	path string
}

func (m *mutating) Open(p string) (Dir, error) {
	d, err := m.MemFS.Open(p)
	return mutDir{d, m, p}, err
}

type mutFile struct {
	FileAttrs
	d    mutDir
	name string
}

func (d mutDir) OpenAttrs(name string) (FileAttrs, error) {
	fa, err := d.Dir.OpenAttrs(name)
	return mutFile{fa, d, name}, err
}

func (f mutFile) Attr(attr string) (string, bool, error) {
	m := f.d.m
	if m.every || m.calls == 0 {
		p := join(f.d.path, f.name)
		n, _ := m.Get(p)
		n.Ctime += 1000
		m.Put(p, n)
	}
	m.calls++
	return f.FileAttrs.Attr(attr)
}

// TestScanStable requires that a change between the lstat and the attribute read of an entry makes a
// second walk, that a change in every walk ends with an unsettled token, and that an unsettled first token
// costs one scan.
func TestScanStable(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	m := &mutating{MemFS: upper("f x")}
	es, tok, err := ScanStable(t.Context(), m, "", newBase(), now, nil)
	if err != nil || len(es) != 1 || !tok.Settled || m.calls != 2 {
		t.Fatalf("one edit: %+v %+v %d reads %v", es, tok, m.calls, err)
	}
	if want, _ := Fingerprint(m, "", now(), nil); !tok.Same(want) {
		t.Fatalf("token %+v is not the token of the final state %+v", tok, want)
	}
	m = &mutating{MemFS: upper("f x"), every: true}
	if es, tok, err = ScanStable(t.Context(), m, "", newBase(), now, nil); err != nil || len(es) == 0 || tok.Settled || tok.Same(tok) {
		t.Fatalf("edits in every walk: %+v %+v %v", es, tok, err)
	}
	m = &mutating{MemFS: upper("f x")}
	m.Put("x", MemNode{Mode: 0o644, Ctime: time.Unix(1000, 0).UnixNano()})
	if _, tok, err = ScanStable(t.Context(), m, "", newBase(), now, nil); err != nil || tok.Settled || m.calls != 1 {
		t.Fatalf("unsettled first token: %+v, %d scans, %v", tok, m.calls, err)
	}
}

type counting struct {
	*MemFS
	walks, xattrs *int
}

type countDir struct {
	Dir
	c counting
}

func (c counting) Open(p string) (Dir, error) {
	d, err := c.MemFS.Open(p)
	return countDir{d, c}, err
}

func (d countDir) Entries() ([]Dirent, error) { *d.c.walks++; return d.Dir.Entries() }

type countFile struct {
	FileAttrs
	n *int
}

func (d countDir) OpenAttrs(name string) (FileAttrs, error) {
	fa, err := d.Dir.OpenAttrs(name)
	return countFile{fa, d.c.xattrs}, err
}

func (f countFile) Attr(attr string) (string, bool, error) {
	*f.n++
	return f.FileAttrs.Attr(attr)
}

func TestScanStableIfReadsOneFingerprintAndNoScanForTheSameTokenAndTheUsualWalksOtherwise(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	var walks, xattrs int
	c := counting{upper("f x"), &walks, &xattrs}
	cur, _ := Fingerprint(c, "", now(), nil)
	type row = struct {
		name string
		skip Skip
		same func(Token) bool
		want bool
		walk int
	}
	for _, tc := range []row{
		{"same token", nil, cur.Same, true, 1},
		{"other token", nil, func(Token) bool { return false }, false, 2},
		{"token under another skip set", NewSkip([]string{"x"}), cur.Same, false, 2},
		{"no token", nil, nil, false, 2},
	} {
		walks, xattrs = 0, 0
		es, tok, unchanged, err := ScanStableIf(t.Context(), c, "", newBase(), now, tc.skip, tc.same)
		if err != nil || unchanged != tc.want || (len(es) == 0) != tc.want || walks != tc.walk || (xattrs == 0) != tc.want || (tc.want && tok.UpperEntries() != 1) {
			t.Errorf("%s: %d entries, unchanged %v, %d walks, %d xattr reads, %v", tc.name, len(es), unchanged, walks, xattrs, err)
		}
	}
}

type hooks struct {
	*MemFS
	open, attrs, entries func(p string)
}

type hookDir struct {
	Dir
	h    *hooks
	path string
}

func (h *hooks) Open(p string) (Dir, error) {
	d, err := h.MemFS.Open(p)
	return hookDir{d, h, p}, err
}

func (d hookDir) Open(name string) (Dir, error) {
	if d.h.open != nil {
		d.h.open(join(d.path, name))
	}
	return d.h.Open(join(d.path, name))
}

func (d hookDir) OpenAttrs(name string) (FileAttrs, error) {
	if d.h.attrs != nil {
		d.h.attrs(join(d.path, name))
	}
	return d.Dir.OpenAttrs(name)
}

func (d hookDir) Entries() ([]Dirent, error) {
	es, err := d.Dir.Entries()
	if d.h.entries != nil {
		d.h.entries(d.path)
	}
	return es, err
}

func nth(n int, at string, f func()) func(string) {
	calls := 0
	return func(p string) {
		if p == at {
			if calls++; calls == n {
				f()
			}
		}
	}
}

// TestScanStableRetriesWhenAnEntryVanishesAfterItWasListed catches a scan that accepts a list that matches
// neither the first token nor the state after the change: a file that holds only its own data, a directory
// that is missing from the list, or one that lists no children.
func TestScanStableRetriesWhenAnEntryVanishesAfterItWasListed(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	for _, tc := range []struct {
		name  string
		base  *memBase
		upper []string
		hook  func(h *hooks)
		want  []Entry
	}{
		{"file replaced by a whiteout before its open", newBase("a/1"), []string{"d a", "m a/1"},
			func(h *hooks) {
				h.attrs = nth(1, "a/1", func() { h.Put("a/1", MemNode{Mode: fs.ModeDevice | fs.ModeCharDevice, Whiteout: true}) })
			}, []Entry{del("a/1")}},
		{"empty directory removed before its open", newBase(), []string{"d e"},
			func(h *hooks) { h.open = nth(2, "e", func() { h.Delete("e") }) }, nil},
		{"empty directory removed after its listing", newBase(), []string{"d e"},
			func(h *hooks) { h.entries = nth(2, "e", func() { h.Delete("e") }) }, nil},
		{"directory removed before its open", newBase(), []string{"d e", "f e/x"},
			func(h *hooks) {
				h.open = nth(2, "e", func() { h.Delete("e"); h.Delete("e/x") })
			}, nil},
	} {
		h := &hooks{MemFS: upper(tc.upper...)}
		tc.hook(h)
		es, tok, err := ScanStable(t.Context(), h, "", tc.base, now, nil)
		want, _ := Fingerprint(h, "", now(), nil)
		if err != nil || !tok.Same(want) || !reflect.DeepEqual(es, tc.want) && len(es)+len(tc.want) != 0 {
			t.Errorf("%s: %+v %+v %v, final state %+v", tc.name, es, tok, err, want)
		}
	}
}

// TestScanStableCreateDuringTheScan requires a retry for an entry created in a directory that the scan has
// not read yet, and the first token for one created in a directory that it has read: the next token differs.
func TestScanStableCreateDuringTheScan(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	add := func(h *hooks, p string) { h.Put(p, MemNode{Mode: 0o644, Size: 1, Ino: 99}) }
	h := &hooks{MemFS: upper("d a", "f a/1", "d b")}
	h.entries = nth(2, "", func() { add(h, "b/new") })
	es, tok, err := ScanStable(t.Context(), h, "", newBase(), now, nil)
	if want, _ := Fingerprint(h, "", now(), nil); err != nil || !tok.Same(want) || len(es) != 2 || es[1].Path != "b/new" {
		t.Errorf("unread directory: %+v %+v %v", es, tok, err)
	}
	h = &hooks{MemFS: upper("d a", "f a/1", "d b")}
	h.entries = nth(2, "a", func() { add(h, "a/new") })
	es, tok, err = ScanStable(t.Context(), h, "", newBase(), now, nil)
	if want, _ := Fingerprint(h, "", now(), nil); err != nil || tok.Same(want) || !tok.Settled || len(es) != 2 {
		t.Errorf("read directory: %+v %+v %v", es, tok, err)
	}
}

// TestScanStableTakesTheModeFromTheStamp catches an executable bit that comes from the listing: a chmod that
// leaves the change time alone between the lstat and the attribute read must show in the list.
func TestScanStableTakesTheModeFromTheStamp(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	h := &hooks{MemFS: upper("f x")}
	h.attrs = nth(1, "x", func() {
		n, _ := h.Get("x")
		n.Mode = 0o755
		h.Put("x", n)
	})
	es, tok, err := ScanStable(t.Context(), h, "", newBase(), now, nil)
	if err != nil || len(es) != 1 || !es[0].Exec || !tok.Settled {
		t.Fatalf("%+v %+v %v", es, tok, err)
	}
}

// TestScanStableTakesTheChangeTimeFromTheDescriptorStat catches a change time that comes from the listing or
// from the first walk: a store that moves it between the lstat and the attribute read, inside the settle
// window, must show in the entry of an unsettled scan.
func TestScanStableTakesTheChangeTimeFromTheDescriptorStat(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	near := now().UnixNano() - 1e6
	h := &hooks{MemFS: upper("f x")}
	n, _ := h.Get("x")
	n.Ctime = near
	h.Put("x", n)
	h.attrs = nth(1, "x", func() {
		n, _ := h.Get("x")
		n.Ctime = near - 1
		h.Put("x", n)
	})
	es, tok, err := ScanStable(t.Context(), h, "", newBase(), now, nil)
	if err != nil || len(es) != 1 || es[0].Ctime != near-1 || tok.Settled {
		t.Fatalf("%+v %+v %v, want the change time %d of the descriptor stat and an unsettled token", es, tok, err, near-1)
	}
}
