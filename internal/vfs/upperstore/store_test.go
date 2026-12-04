package upperstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

const root = upperstore.RootUnode

type baseFS map[string][]byte

type blob struct{ *bytes.Reader }

func (blob) Close() error { return nil }

func (b baseFS) Blob(origin string) (upperstore.Blob, error) {
	return blob{bytes.NewReader(b[origin])}, nil
}

var testBase = baseFS{"o/abcd": []byte("ABCD"), "o/big": bytes.Repeat([]byte("0123456789abcdef"), 1<<14)}

type step struct {
	op, name, to, origin string
	off, size            int64
	data                 []byte
	whiteout             bool
}

func openStore(t *testing.T, d upperstore.Disk, boot string, limit int64, clk clock.Clock) *upperstore.Store {
	t.Helper()
	if clk == nil {
		clk = quartz.NewMock(t)
	}
	s, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: boot, Clock: clk, SegmentLimit: limit})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func run(s *upperstore.Store, st step) error {
	switch st.op {
	case "create":
		_, err := s.Create(root, st.name, upperstore.NewNode{Kind: upperstore.KindFile, Mode: 0o644, Origin: st.origin})
		return err
	case "flush":
		return s.Flush()
	case "rename":
		return s.Rename(root, st.name, root, st.to)
	case "remove":
		return s.Remove(root, st.name, st.whiteout)
	}
	e, err := s.Lookup(root, st.name)
	if err != nil {
		return err
	}
	if st.op == "write" {
		return s.Write(e.Unode, st.off, st.data)
	}
	return s.SetAttr(e.Unode, upperstore.AttrUpdate{Size: &st.size})
}

type model struct {
	files map[string][]byte
	white map[string]bool
}

func (m *model) apply(st step) {
	f := m.files[st.name]
	switch st.op {
	case "create":
		m.files[st.name] = append([]byte{}, testBase[st.origin]...)
		delete(m.white, st.name)
	case "write":
		if end := int(st.off) + len(st.data); end > len(f) {
			f = append(f, make([]byte, end-len(f))...)
		}
		copy(f[st.off:], st.data)
		m.files[st.name] = f
	case "trunc":
		m.files[st.name] = append(f[:min(int(st.size), len(f))], make([]byte, max(0, int(st.size)-len(f)))...)
	case "rename":
		m.files[st.to] = f
		delete(m.files, st.name)
	case "remove":
		delete(m.files, st.name)
		m.white[st.name] = st.whiteout
	}
}

func show(name string, b []byte) string {
	if len(b) > 64 {
		return fmt.Sprintf("%s=%d/%x", name, len(b), crc32.ChecksumIEEE(b))
	}
	return fmt.Sprintf("%s=%q", name, b)
}

func (m *model) dump() string {
	var out []string
	for n, b := range m.files {
		out = append(out, show(n, b))
	}
	for n, w := range m.white {
		if w {
			out = append(out, n+"=whiteout")
		}
	}
	slices.Sort(out)
	return strings.Join(out, " ")
}

func storeDump(t *testing.T, s *upperstore.Store) string {
	t.Helper()
	es, err := s.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range es {
		a, err := s.GetAttr(e.Unode)
		if e.Whiteout {
			out = append(out, e.Name+"=whiteout")
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.Read(e.Unode, 0, int(a.Size))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, show(e.Name, b))
	}
	slices.Sort(out)
	return strings.Join(out, " ")
}

type outcome struct {
	crashed  int
	got      string
	models   []string
	lo, hi   int
	seqs     []uint64
	restored *upperstore.Store
}

// crashRun plays the script, stops the disk at the nth point (none when n is 0, then the power fails at the
// end), restarts, and returns what replay rebuilt next to the models the replay may equal.
func crashRun(t *testing.T, script []step, mode upperstore.CrashMode, seed int64, n int, limit int64) outcome {
	t.Helper()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", limit, nil)
	m := &model{files: map[string][]byte{}, white: map[string]bool{}}
	o := outcome{models: []string{""}, seqs: []uint64{s.Seq()}, crashed: len(script)}
	if n > 0 {
		d.CrashAt(n, mode, seed)
	}
	for i, st := range script {
		if err := run(s, st); err != nil {
			if !errors.Is(err, upperstore.ErrCrashed) {
				t.Fatal(err)
			}
			o.crashed = i
			m.apply(st)
			o.models = append(o.models, m.dump())
			break
		}
		if st.op == "flush" {
			o.lo = i + 1
		}
		m.apply(st)
		o.models, o.seqs = append(o.models, m.dump()), append(o.seqs, s.Seq())
	}
	if o.crashed == len(script) {
		d.Crash(mode, seed)
	}
	o.hi = min(o.crashed+1, len(o.models)-1)
	if mode == upperstore.KeepAll {
		o.lo = o.crashed
	}
	d.Restart()
	o.restored = openStore(t, d, "b2", limit, nil)
	o.got = storeDump(t, o.restored)
	return o
}

func (o outcome) matches() (int, bool) {
	for j := o.lo; j <= o.hi; j++ {
		if o.models[j] == o.got {
			return j, true
		}
	}
	return 0, false
}

// points counts the points that the script passes, and those that it passes before its last step.
func points(t *testing.T, script []step, limit int64) (before, n int) {
	t.Helper()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", limit, nil)
	start := len(d.Hits())
	for i, st := range script {
		if i == len(script)-1 {
			before = len(d.Hits()) - start
		}
		if err := run(s, st); err != nil {
			t.Fatal(err)
		}
	}
	return before, len(d.Hits()) - start
}

type modeSeed struct {
	mode upperstore.CrashMode
	seed int64
}

var modes = []modeSeed{{upperstore.KeepAll, 0}, {upperstore.DropUnflushed, 0}, {upperstore.RandomSubset, 1}, {upperstore.RandomSubset, 2}}

// sweep runs the script with a crash at every point in every mode and calls check on each result. With
// lastOnly the points of the steps before the last one are left out.
type sweep struct {
	script   []step
	limit    int64
	lastOnly bool
	modes    []modeSeed
	check    func(o outcome)
}

func (sw sweep) run(t *testing.T) {
	t.Helper()
	before, n := points(t, sw.script, sw.limit)
	if !sw.lastOnly {
		before = 0
	}
	ms := sw.modes
	if ms == nil {
		ms = modes
	}
	for _, m := range ms {
		for p := 0; p <= n; p++ {
			if p > 0 && p <= before {
				continue
			}
			o := crashRun(t, sw.script, m.mode, m.seed, p, sw.limit)
			if _, ok := o.matches(); !ok {
				t.Fatalf("mode %d seed %d point %d (step %d): replay gave %q, want one of %q", m.mode, m.seed, p, o.crashed, o.got, o.models[o.lo:o.hi+1])
			}
			if sw.check != nil {
				sw.check(o)
			}
		}
	}
}

func w(name string, off int64, s string) step {
	return step{op: "write", name: name, off: off, data: []byte(s)}
}

func TestAcknowledgedOverwriteSurvivesRestart(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f"}, w("f", 0, "AAAAAAAA"), {op: "flush"}, w("f", 2, "zzz"), {op: "flush"}}
	sweep{script: script}.run(t)
	o := crashRun(t, script, upperstore.DropUnflushed, 0, 0, 0)
	if o.got != `f="AAzzzAAA"` {
		t.Fatalf("after a flush that followed the write: %q", o.got)
	}
}

func TestOverlappingWritesAndTruncateReplay(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(7, 1))
	cur, script := "f", []step{{op: "create", name: "f"}}
	for range 28 {
		switch r.IntN(6) {
		case 0, 1, 2:
			script = append(script, w(cur, int64(r.IntN(24)), strings.Repeat(string(rune('a'+r.IntN(26))), 1+r.IntN(8))))
		case 3:
			script = append(script, step{op: "trunc", name: cur, size: int64(r.IntN(30))})
		case 4:
			script = append(script, step{op: "flush"})
		case 5:
			next := map[string]string{"f": "g", "g": "f"}[cur]
			script, cur = append(script, step{op: "rename", name: cur, to: next}), next
		}
	}
	sweep{script: script}.run(t)
	if o := crashRun(t, script, upperstore.KeepAll, 0, 0, 0); o.got != o.models[len(script)] {
		t.Fatalf("restart without a crash: %q, want %q", o.got, o.models[len(script)])
	}
}

func TestCrashInsideOneOperation(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("xyz"), 8<<20/3+1)[:8<<20]
	for _, c := range []struct {
		name  string
		setup []step
		op    step
		modes []modeSeed
	}{
		{"8 MiB write", []step{{op: "create", name: "f"}}, step{op: "write", name: "f", data: big}, []modeSeed{modes[0], modes[2]}},
		{"copy-up with a write", []step{{op: "create", name: "f", origin: "o/abcd"}}, w("f", 1, "zz"), nil},
		{"rename over a file", []step{{op: "create", name: "a"}, w("a", 0, "AAAA"), {op: "create", name: "b"}, w("b", 0, "BB")}, step{op: "rename", name: "a", to: "b"}, nil},
		{"remove with a whiteout", []step{{op: "create", name: "a"}, w("a", 0, "AAAA")}, step{op: "remove", name: "a", whiteout: true}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			sweep{script: slices.Concat(c.setup, []step{{op: "flush"}, c.op}), lastOnly: true, modes: c.modes}.run(t)
		})
	}
}

func TestFlushMakesNewNamesDurable(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f", origin: "o/big"}, w("f", 0, "q"), {op: "create", name: "g"}, w("g", 0, "z"), {op: "flush"}}
	o := crashRun(t, script, upperstore.DropUnflushed, 0, 0, 64)
	if want := o.models[len(script)]; o.got != want {
		t.Fatalf("after a flush and a power loss: %q, want %q", o.got, want)
	}
}

func TestFlushRunsEveryTwoHundredMillisecondsWhileRecordsWait(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		wait time.Duration
		want string
	}{{199 * time.Millisecond, ""}, {200 * time.Millisecond, `f="A"`}} {
		d, clk := upperstore.NewFakeDisk(), quartz.NewMock(t)
		s := openStore(t, d, "b1", 0, clk)
		for _, st := range []step{{op: "create", name: "f"}, w("f", 0, "A")} {
			if err := run(s, st); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(c.wait).MustWait(context.Background())
		d.Crash(upperstore.DropUnflushed, 0)
		d.Restart()
		if got := storeDump(t, openStore(t, d, "b2", 0, nil)); got != c.want {
			t.Errorf("after %v: %q, want %q", c.wait, got, c.want)
		}
	}
}

func TestTruncateOfAnOriginFileCopiesUpFirst(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f", origin: "o/abcd"}, {op: "trunc", name: "f", size: 1}, {op: "trunc", name: "f", size: 4}, w("f", 3, "Z"), {op: "flush"}}
	for _, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed} {
		if o := crashRun(t, script, mode, 0, 0, 0); o.got != `f="A\x00\x00Z"` {
			t.Errorf("mode %d: %q", mode, o.got)
		}
	}
}

func TestRestartToken(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f"}, w("f", 0, "AB"), {op: "flush"}, w("f", 2, strings.Repeat("c", 2<<20+5)), w("f", 0, "Z")}
	sweep{script: script, check: func(o outcome) {
		j, _ := o.matches()
		if j < len(o.seqs) && o.restored.Seq() != o.seqs[j]+1 && (j > 0 || o.restored.Seq() != o.seqs[0]) {
			t.Fatalf("seq after restart %d, want %d after the last replayed operation", o.restored.Seq(), o.seqs[j]+1)
		}
		if !strings.HasPrefix(o.restored.Token(), "b2:") {
			t.Fatalf("token %q has no new boot", o.restored.Token())
		}
	}}.run(t)
}
