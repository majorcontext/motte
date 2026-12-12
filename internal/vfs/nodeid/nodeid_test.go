package nodeid

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

var update = flag.Bool("update", false, "rewrite the golden file")

func TestDecodeRefusesIdsNoEncoderMakes(t *testing.T) {
	t.Parallel()
	for _, id := range []ID{0, 2, 3, 1 << 40, ID(MaxSlot+1) << 1, math.MaxUint64, math.MaxUint64 - 1} {
		if r, err := Decode(id); err == nil {
			t.Errorf("Decode(%d) = %+v, want an error", id, r)
		}
	}
	for _, c := range []struct {
		id  ID
		ref Ref
	}{{Root, Ref{Dir: true, Slot: 1}}, {4, Ref{Dir: true, Slot: 2}}} {
		if r, err := Decode(c.id); err != nil || r != c.ref {
			t.Errorf("Decode(%d) = %+v, %v", c.id, r, err)
		}
	}
}

func TestEncodeDecodeRoundTripsAndKeepsKindsApart(t *testing.T) {
	t.Parallel()
	seen := map[ID]string{}
	add := func(id ID, what string) {
		if prev, dup := seen[id]; dup {
			t.Errorf("id %d is both %s and %s", id, prev, what)
		}
		seen[id] = what
	}
	for _, p := range []uint64{1, 2, 3, MaxSlot} {
		for _, i := range []uint32{0, 1, 7, MaxIndex} {
			id, err := EntryID(p, i)
			if err != nil {
				t.Fatal(err)
			}
			if r, err := Decode(id); err != nil || r != (Ref{Parent: p, Index: i}) {
				t.Errorf("entry %d/%d: %d decodes to %+v, %v", p, i, id, r, err)
			}
			add(id, "entry")
		}
		if p >= 2 {
			id, _ := DirID(p)
			if r, err := Decode(id); err != nil || r != (Ref{Dir: true, Slot: p}) {
				t.Errorf("dir %d: %d decodes to %+v, %v", p, id, r, err)
			}
			add(id, "dir")
		}
	}
	add(Root, "root")
	if _, err := EntryID(1, MaxIndex+1); err == nil {
		t.Error("an index over the bound was encoded")
	}
	if _, err := DirID(MaxSlot + 1); err == nil {
		t.Error("a slot over the bound was encoded")
	}
}

func TestTableGivesStableDistinctSlotsAndRefusesUnknownParents(t *testing.T) {
	t.Parallel()
	tb := NewTable(nil)
	a, _ := tb.Slot(RootSlot, 3)
	b, _ := tb.Slot(RootSlot, 4)
	c, _ := tb.Slot(a, 0)
	again, _ := tb.Slot(RootSlot, 3)
	if a != 2 || b != 3 || c != 4 || again != a {
		t.Errorf("slots %d %d %d %d, want 2 3 4 2", a, b, c, again)
	}
	if k, ok := tb.Lookup(c); !ok || k != (Key{a, 0}) {
		t.Errorf("Lookup = %+v, %v", k, ok)
	}
	if _, ok := tb.Lookup(99); ok {
		t.Error("Lookup of a slot that was never issued succeeded")
	}
	if _, err := tb.Slot(99, 0); !errors.Is(err, ErrInvalid) {
		t.Errorf("unknown parent: %v", err)
	}
	if _, err := tb.Slot(RootSlot, MaxIndex+1); !errors.Is(err, ErrInvalid) {
		t.Errorf("index over the bound: %v", err)
	}
	if tb.Len() != 3 {
		t.Errorf("Len = %d, want 3", tb.Len())
	}
}

func TestABatchThatTheLogRefusesIsNotVisible(t *testing.T) {
	t.Parallel()
	l := &MemLog{}
	tb := NewTable(l)
	if _, err := tb.Slot(RootSlot, 1); err != nil {
		t.Fatal(err)
	}
	l.Fail(errors.New("disk full"))
	out := make([]uint64, 3)
	if err := tb.Slots([]Key{{RootSlot, 1}, {RootSlot, 2}, {RootSlot, 3}}, out); err == nil {
		t.Fatal("the append failed and Slots succeeded")
	}
	if tb.Len() != 1 {
		t.Errorf("Len = %d after a failed batch, want 1", tb.Len())
	}
	l.Fail(nil)
	if s, err := tb.Slot(RootSlot, 2); err != nil || s != 3 {
		t.Errorf("slot after recovery = %d, %v, want 3: a failed batch must not use up numbers", s, err)
	}
}

func fill(tb *Table) {
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				p := RootSlot
				if i > 3 {
					p = uint64(2 + (i+g)%4)
				}
				_, _ = tb.Slot(p, uint32(i%37+g))
			}
		}()
	}
	wg.Wait()
}

func TestReplayOfTheLogGivesTheLiveTable(t *testing.T) {
	t.Parallel()
	hd := Header{Key: [16]byte{1, 2}, Base: [20]byte{9}, Salt: "layer"}
	path := filepath.Join(t.TempDir(), "nodes.log")
	fl, err := CreateFileLog(path, hd)
	if err != nil {
		t.Fatal(err)
	}
	ml := &MemLog{}
	live := NewTable(multi{fl, ml})
	fill(live)
	if err := fl.Close(); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	h, rep, err := Replay(data)
	if err != nil || h != hd {
		t.Fatalf("Replay = %+v, %v", h, err)
	}
	if !reflect.DeepEqual(rep.keys, live.keys) {
		t.Error("the replayed table differs from the live one")
	}
	if !reflect.DeepEqual(ml.Records(), recordsOf(live)) {
		t.Error("the in-memory log differs from the live table")
	}
}

type multi []Log

func (m multi) Append(r []Record) error {
	for _, l := range m {
		if err := l.Append(r); err != nil {
			return err
		}
	}
	return nil
}

func recordsOf(t *Table) []Record {
	var out []Record
	for i, k := range t.keys {
		out = append(out, Record{Slot: uint64(i) + 2, Key: k})
	}
	return out
}

func TestReplayStopsAtTheFirstDamagedRecord(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "n")
	fl, _ := CreateFileLog(path, Header{})
	tb := NewTable(fl)
	for i := range 5 {
		_, _ = tb.Slot(RootSlot, uint32(i))
	}
	_ = fl.Close()
	data, _ := os.ReadFile(path)
	cut := func(b []byte, f func([]byte) []byte) []byte { return f(append([]byte(nil), b...)) }
	for name, c := range map[string]struct {
		data []byte
		want int
	}{
		"torn tail":       {data[:len(data)-3], 4},
		"flipped byte":    {cut(data, func(b []byte) []byte { b[len(b)-6] ^= 1; return b }), 4},
		"whole":           {data, 5},
		"zero tail":       {append(append([]byte(nil), data...), make([]byte, 100)...), 5},
		"bad parent":      {append(append([]byte(nil), data...), frame(nil, Record{Slot: 7, Key: Key{500, 0}})...), 5},
		"slot gap":        {append(append([]byte(nil), data...), frame(nil, Record{Slot: 9, Key: Key{1, 9}})...), 5},
		"duplicate":       {append(append([]byte(nil), data...), frame(nil, Record{Slot: 7, Key: Key{1, 0}})...), 5},
		"index too large": {append(append([]byte(nil), data...), frame(nil, Record{Slot: 7, Key: Key{1, MaxIndex + 1}})...), 5},
	} {
		_, rep, err := Replay(c.data)
		var re *ReplayError
		if ((name == "whole" || name == "zero tail") == (err != nil)) || (err != nil && !errors.As(err, &re)) {
			t.Errorf("%s: error %v", name, err)
		}
		if rep == nil || rep.Len() != c.want {
			t.Errorf("%s: replayed %d directories, want %d", name, rep.Len(), c.want)
		}
	}
	for _, bad := range [][]byte{nil, []byte("nope"), data[:10], cut(data, func(b []byte) []byte { b[3] ^= 1; return b }), cut(data, func(b []byte) []byte { b[6] ^= 1; return b })} {
		if _, _, err := Replay(bad); err == nil {
			t.Errorf("a damaged header replayed: %q", bad[:min(len(bad), 8)])
		}
	}
}

func TestAFailedGrowthStopsTheLogAndLeavesTheFileReadable(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "n")
	fl, _ := CreateFileLog(path, Header{})
	tb := NewTable(fl)
	if _, err := tb.Slot(RootSlot, 0); err != nil {
		t.Fatal(err)
	}
	fl.mu.Lock()
	_ = fl.f.Close()
	fl.size = len(fl.data) - 1
	fl.mu.Unlock()
	if _, err := tb.Slot(RootSlot, 1); err == nil {
		t.Fatal("a log that cannot grow took a record")
	}
	if _, err := tb.Slot(RootSlot, 2); err == nil || tb.Len() != 1 {
		t.Errorf("the log accepted a record after a failed growth, Len %d", tb.Len())
	}
	data, _ := os.ReadFile(path)
	if _, rep, err := Replay(data); err != nil || rep.Len() != 1 {
		t.Errorf("the file replays to %v, %v", rep, err)
	}
}

func TestARecordIsInTheFileWhenSlotReturns(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "n")
	fl, _ := CreateFileLog(path, Header{})
	defer fl.Close()
	tb := NewTable(fl)
	for i := range 3 {
		if _, err := tb.Slot(RootSlot, uint32(i)); err != nil {
			t.Fatal(err)
		}
		data, _ := os.ReadFile(path)
		if _, rep, err := Replay(data); err != nil || rep.Len() != i+1 {
			t.Fatalf("after slot %d the file replays to %v, %v", i, rep, err)
		}
	}
}

func TestLogFormatIsPinned(t *testing.T) {
	t.Parallel()
	b := Header{Key: [16]byte{1}, Base: [20]byte{2}, Salt: "s"}.marshal()
	b = frame(b, Record{Slot: 2, Key: Key{1, 5}})
	b = frame(b, Record{Slot: 3, Key: Key{2, 300}})
	if *update {
		if err := os.WriteFile("testdata/log.golden", b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile("testdata/log.golden")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(golden, b) {
		t.Error("the log format changed")
	}
	if _, tb, err := Replay(golden); err != nil || tb.Len() != 2 {
		t.Errorf("the fixture replays to %v, %v", tb, err)
	}
}

func bytesHex(b []byte) string {
	const d = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, c := range b {
		out = append(out, d[c>>4], d[c&15])
	}
	return string(out)
}

func TestReserveByWriteExtendsWithoutTouchingTheFileHead(t *testing.T) {
	t.Parallel()
	f, err := os.Create(filepath.Join(t.TempDir(), "r"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	_, _ = f.WriteAt([]byte("head"), 0)
	if err := reserveByWrite(f, 200<<10); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(f.Name())
	if len(data) != 200<<10 || string(data[:4]) != "head" || data[4] != 0 {
		t.Errorf("file of %d bytes starts %q", len(data), data[:8])
	}
}

func TestOpenFileLogContinuesTheLogAndExtendReplaysOnlyTheTail(t *testing.T) {
	t.Parallel()
	hd := Header{Key: [16]byte{3}, Base: [20]byte{4}}
	path := filepath.Join(t.TempDir(), "nodes.log")
	fl, err := CreateFileLog(path, hd)
	if err != nil {
		t.Fatal(err)
	}
	live := NewTable(fl)
	fill(live)
	early := live.Len()
	cut := fl.Position()
	mid, _ := os.ReadFile(path)
	pre := NewTable(nil)
	if _, err := Extend(pre, mid, headerLen(t, mid)); err != nil || pre.Len() != early {
		t.Fatalf("Extend of the whole records: %d dirs, %v, want %d", pre.Len(), err, early)
	}
	if _, err := live.Slot(RootSlot, 900); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	next, h, tbl, err := OpenFileLog(f)
	if err != nil || h != hd || tbl.Len() != early+1 || next.Position() <= cut {
		t.Fatalf("OpenFileLog = %v, %+v, %d dirs, position %d (was %d)", err, h, tbl.Len(), next.Position(), cut)
	}
	if _, err := tbl.Slot(RootSlot, 901); err != nil {
		t.Fatal(err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	end, err := Extend(pre, data, cut)
	if err != nil || pre.Len() != early+2 || end != len(data) {
		t.Fatalf("Extend of the tail: %d dirs, end %d of %d, %v, want %d dirs", pre.Len(), end, len(data), err, early+2)
	}
	if _, rep, err := Replay(data); err != nil || !reflect.DeepEqual(rep.keys, pre.keys) {
		t.Fatalf("Replay of the continued log differs from the extended table: %v", err)
	}
}

func TestOpenFileLogRefusesADamagedLog(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "nodes.log")
	fl, err := CreateFileLog(path, Header{})
	if err != nil {
		t.Fatal(err)
	}
	fill(NewTable(fl))
	if err := fl.Close(); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	data[len(data)-2] ^= 0xff
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var re *ReplayError
	if _, _, _, err := OpenFileLog(f); !errors.As(err, &re) {
		t.Fatalf("OpenFileLog of a damaged log returned %v, want a ReplayError", err)
	}
}

func headerLen(t *testing.T, data []byte) int {
	t.Helper()
	r := bytes.NewReader(data)
	if _, err := readHeader(data, r); err != nil {
		t.Fatal(err)
	}
	return len(data) - r.Len()
}

func TestOpenFileLogFromReplaysOnlyTheTailAndRefusesAnotherLog(t *testing.T) {
	t.Parallel()
	hd := Header{Key: [16]byte{5}, Base: [20]byte{6}}
	path := filepath.Join(t.TempDir(), "nodes.log")
	fl, err := CreateFileLog(path, hd)
	if err != nil {
		t.Fatal(err)
	}
	live := NewTable(fl)
	fill(live)
	cut := fl.Position()
	early, _ := os.ReadFile(path)
	pre := NewTable(nil)
	if _, err := Extend(pre, early, headerLen(t, early)); err != nil {
		t.Fatal(err)
	}
	if _, err := live.Slot(RootSlot, 900); err != nil {
		t.Fatal(err)
	}
	open := func() *os.File {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	other := open()
	defer other.Close()
	if _, _, err := OpenFileLogFrom(other, Header{Key: [16]byte{9}, Base: hd.Base}, pre, cut); err == nil {
		t.Fatal("a log with another key was taken over")
	}
	next, tbl, err := OpenFileLogFrom(open(), hd, pre, cut)
	if err != nil || tbl.Len() != live.Len() || next.Position() <= cut {
		t.Fatalf("OpenFileLogFrom = %v, %d dirs, position %d, want %d dirs", err, tbl.Len(), next.Position(), live.Len())
	}
	if _, err := tbl.Slot(RootSlot, 901); err != nil {
		t.Fatal(err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	if _, rep, err := Replay(data); err != nil || rep.Len() != live.Len()+1 {
		t.Fatalf("the continued log has %d dirs (%v), want %d", rep.Len(), err, live.Len()+1)
	}
}

func TestAReplayStopsWithTheCauseOfItsContext(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "nodes.log")
	fl, err := CreateFileLog(path, Header{})
	if err != nil {
		t.Fatal(err)
	}
	fill(NewTable(fl))
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, _, err := OpenFileLogCtx(ctx, f); !errors.Is(err, context.Canceled) {
		t.Fatalf("OpenFileLogCtx = %v, want the cancellation", err)
	}
}

func TestAnOffsetBeyondTheLogIsAnErrorNotAPanic(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "nodes.log")
	hd := Header{Key: [16]byte{1}}
	fl, err := CreateFileLog(path, hd)
	if err != nil {
		t.Fatal(err)
	}
	fill(NewTable(fl))
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var re *ReplayError
	if _, _, err := OpenFileLogFrom(f, hd, NewTable(nil), 1<<30); !errors.As(err, &re) {
		t.Fatalf("OpenFileLogFrom beyond the log = %v, want a ReplayError", err)
	}
	if _, err := Extend(NewTable(nil), nil, -1); !errors.As(err, &re) {
		t.Fatalf("Extend at -1 = %v", err)
	}
}
