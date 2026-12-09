package npack

import (
	"math"
	"slices"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

func TestARowOutsideTheEntryContractLeavesTheGraphWithoutLocations(t *testing.T) {
	t.Parallel()
	const end = 1 << 20
	cs := []midx.Commit{{SHA: midx.SHA{1}}, {SHA: midx.SHA{2}, Parents: []midx.SHA{{1}}}}
	good := location{off: HeaderSize, stored: 10, logical: 10}
	for name, bad := range map[string]location{
		"offset in the header": {off: HeaderSize - 1, stored: 10, logical: 10},
		"offset past the end":  {off: end + 1, stored: 1, logical: 1},
		"stored past the end":  {off: end - 5, stored: 10, logical: 10},
		"wrapping offset":      {off: math.MaxUint64 - 2, stored: 10, logical: 10},
		"empty raw":            {off: HeaderSize},
	} {
		b := buildGraphWith(slices.Clone(cs), []location{good, bad}, nil, nil)
		g, err := parseGraphIn(b, end)
		if err != nil || g.n != 2 {
			t.Fatalf("%s: parse = %v, want the graph kept", name, err)
		}
		if _, ok := g.Locate(cs[0].SHA); ok || !g.LocationsDamaged() {
			t.Errorf("%s: Locate found a row, damaged %v; want no locations and damage reported", name, g.LocationsDamaged())
		}
	}
	short := resealGraph(buildGraphWith(slices.Clone(cs), []location{good, good}, nil, nil), func(b []byte) []byte {
		at := len(b) - 12 - 16
		b = append(b[:at:at], b[at+16:]...)
		le.PutUint32(b[len(b)-12-20:], 16)
		return b
	})
	if g, err := parseGraphIn(short, end); err != nil || !g.LocationsDamaged() {
		t.Errorf("an extension of the wrong length: err %v, want the graph kept and the locations damaged", err)
	}
}

func resealGraph(b []byte, edit func([]byte) []byte) []byte {
	b = edit(append([]byte(nil), b[:len(b)-32]...))
	sum := sum256(b)
	return append(b, sum[:]...)
}

func TestADamagedListLeavesTheGraphWithoutIt(t *testing.T) {
	t.Parallel()
	const end = 1 << 20
	cs := []midx.Commit{{SHA: midx.SHA{3}}}
	locs := []location{{off: HeaderSize, stored: 10, logical: 10}}
	list := func(k uint32, names ...byte) func([]byte) []byte {
		return func(b []byte) []byte {
			b = le.AppendUint32(b[:len(b)-24], k)
			for _, n := range names {
				b = append(append(b, n), make([]byte, 19)...)
			}
			le.PutUint32(b[len(b)-4-20*len(names)-4:], uint32(4+20*len(names)))
			return b
		}
	}
	for name, edit := range map[string]func([]byte) []byte{
		"a count past the names": list(2, 1),
		"an extreme count":       list(math.MaxUint32, 1),
		"duplicate names":        list(2, 1, 1),
		"unsorted names":         list(2, 2, 1),
		"a name of the graph":    list(1, 3),
		"a short payload": func(b []byte) []byte {
			b = append(b[:len(b)-24], 1, 2, 3)
			le.PutUint32(b[len(b)-7:], 3)
			return b
		},
	} {
		b := resealGraph(buildGraphWith(slices.Clone(cs), locs, []gitpack.SHA{{1}}, nil), edit)
		for entry, parse := range map[string]func([]byte) (*Graph, error){"ParseGraph": parseGraph, "Pack.ParseGraph": func(b []byte) (*Graph, error) { return parseGraphIn(b, end) }} {
			g, err := parse(b)
			if err != nil || g.n != 1 || !g.OmittedDamaged() || g.Absent(midx.SHA{9}) || g.Omitted(midx.SHA{1}) {
				t.Errorf("%s, %s: err %v; want the graph kept with no list and the damage reported", name, entry, err)
			}
		}
	}
	none, _ := parseGraphIn(buildGraphWith(slices.Clone(cs), nil, nil, nil), end)
	empty, err := parseGraphIn(buildGraphWith(slices.Clone(cs), locs, nil, nil), end)
	if err != nil || none.Absent(midx.SHA{9}) || !empty.Absent(midx.SHA{9}) || empty.Absent(midx.SHA{3}) || empty.OmittedDamaged() {
		t.Errorf("err %v: a graph with no extension must not prove absence, and an empty list proves it for every name outside the graph", err)
	}
}
