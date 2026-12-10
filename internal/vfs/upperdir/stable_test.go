package upperdir

import (
	"fmt"
	"testing"
	"time"
)

// mutating changes the tree during the walk of Scan: at the first Xattr call, or at every one.
type mutating struct {
	*MemFS
	every bool
	calls int
}

type mutDir struct {
	Dir
	m *mutating
}

func (m *mutating) Open(p string) (Dir, error) {
	d, err := m.MemFS.Open(p)
	return mutDir{d, m}, err
}

func (d mutDir) Xattr(name, attr string) (string, bool, error) {
	if d.m.every || d.m.calls == 0 {
		d.m.Put(fmt.Sprint("g", d.m.calls), MemNode{Mode: 0o644, Size: 1, Ctime: 1, Ino: uint64(d.m.calls + 10)})
	}
	d.m.calls++
	return d.Dir.Xattr(name, attr)
}

// TestScanStable requires that an edit during the first walk makes a second walk whose entries include it,
// that an edit during every walk ends with an unsettled token, and that an unsettled first token costs one scan.
func TestScanStable(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	m := &mutating{MemFS: upper("f x")}
	es, tok, err := ScanStable(t.Context(), m, "", newBase(), now, nil)
	if err != nil || len(es) != 2 || !tok.Settled {
		t.Fatalf("one edit: %+v %+v %v", es, tok, err)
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
	stats, xattrs *int
}

type countDir struct {
	Dir
	c counting
}

func (c counting) Open(p string) (Dir, error) {
	d, err := c.MemFS.Open(p)
	return countDir{d, c}, err
}

func (d countDir) Stat() (Dirent, error) { *d.c.stats++; return d.Dir.Stat() }

func (d countDir) Xattr(name, attr string) (string, bool, error) {
	*d.c.xattrs++
	return d.Dir.Xattr(name, attr)
}

func TestScanStableIfReadsOneFingerprintAndNoScanForTheSameTokenAndTheUsualWalksOtherwise(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	var stats, xattrs int
	c := counting{upper("f x"), &stats, &xattrs}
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
		stats, xattrs = 0, 0
		es, tok, unchanged, err := ScanStableIf(t.Context(), c, "", newBase(), now, tc.skip, tc.same)
		if err != nil || unchanged != tc.want || (len(es) == 0) != tc.want || stats != tc.walk || (xattrs == 0) != tc.want || (tc.want && tok.UpperEntries() != 1) {
			t.Errorf("%s: %d entries, unchanged %v, %d fingerprints, %d xattr reads, %v", tc.name, len(es), unchanged, stats, xattrs, err)
		}
	}
}
