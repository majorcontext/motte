package upperstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	case "checkpoint":
		return s.Checkpoint()
	case "rename":
		return s.Rename(root, st.name, root, st.to, st.whiteout)
	case "remove":
		return s.Remove(root, st.name, st.whiteout)
	case "renamebase":
		return s.RenameBase(root, st.name, upperstore.NewNode{Kind: upperstore.KindFile, Mode: 0o644, Origin: st.origin}, root, st.to)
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
		if st.whiteout {
			m.white[st.name] = true
		}
	case "remove":
		delete(m.files, st.name)
		m.white[st.name] = st.whiteout
	case "renamebase":
		m.files[st.to] = append([]byte{}, testBase[st.origin]...)
		m.white[st.name] = true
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

type cfg struct {
	limit int64
	fine  bool
}

type outcome struct {
	crashed  int
	got      string
	again    string
	models   []string
	lo, hi   int
	seqs     []uint64
	restored *upperstore.Store
	disk     *upperstore.FakeDisk
	valid    int
}

// crashRun plays the script, stops the disk at the nth point (none when n is 0, then the power fails at the
// end), restarts, and returns what replay rebuilt next to the models the replay may equal.
func crashRun(t *testing.T, script []step, mode upperstore.CrashMode, seed int64, n int, c cfg) outcome {
	t.Helper()
	d := upperstore.NewFakeDisk()
	d.SetFineTear(c.fine)
	s := openStore(t, d, "b1", c.limit, nil)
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
		if st.op == "flush" || st.op == "checkpoint" {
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
	o.disk, o.valid = d, validSnapshots(t, d)
	o.restored = openStore(t, d, "b2", c.limit, nil)
	o.got = storeDump(t, o.restored)
	if err := o.restored.Flush(); err != nil {
		t.Fatal(err)
	}
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	o.again = storeDump(t, openStore(t, d, "b3", c.limit, nil))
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
func points(t *testing.T, script []step, c cfg) (before, n int) {
	t.Helper()
	d := upperstore.NewFakeDisk()
	d.SetFineTear(c.fine)
	s := openStore(t, d, "b1", c.limit, nil)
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
	cfg      cfg
	lastOnly bool
	modes    []modeSeed
	check    func(o outcome)
}

func (sw sweep) run(t *testing.T) {
	t.Helper()
	before, n := points(t, sw.script, sw.cfg)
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
			o := crashRun(t, sw.script, m.mode, m.seed, p, sw.cfg)
			if _, ok := o.matches(); !ok {
				t.Fatalf("mode %d seed %d point %d (step %d): replay gave %q, want one of %q", m.mode, m.seed, p, o.crashed, o.got, o.models[o.lo:o.hi+1])
			}
			if o.again != o.got {
				t.Fatalf("mode %d seed %d point %d: a flush and a power loss after the restart changed %q to %q", m.mode, m.seed, p, o.got, o.again)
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
	o := crashRun(t, script, upperstore.DropUnflushed, 0, 0, cfg{})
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
	if o := crashRun(t, script, upperstore.KeepAll, 0, 0, cfg{}); o.got != o.models[len(script)] {
		t.Fatalf("restart without a crash: %q, want %q", o.got, o.models[len(script)])
	}
}

func TestCrashInsideOneOperation(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("xyz"), 3<<20/3+1)[:3<<20]
	for _, c := range []struct {
		name  string
		setup []step
		op    step
		modes []modeSeed
	}{
		{"3 MiB write", []step{{op: "create", name: "f"}}, step{op: "write", name: "f", data: big}, []modeSeed{modes[0], modes[2]}},
		{"copy-up with a write", []step{{op: "create", name: "f", origin: "o/abcd"}}, w("f", 1, "zz"), nil},
		{"rename over a file", []step{{op: "create", name: "a"}, w("a", 0, "AAAA"), {op: "create", name: "b"}, w("b", 0, "BB")}, step{op: "rename", name: "a", to: "b"}, nil},
		{"remove with a whiteout", []step{{op: "create", name: "a"}, w("a", 0, "AAAA")}, step{op: "remove", name: "a", whiteout: true}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			sweep{script: slices.Concat(c.setup, []step{{op: "flush"}, c.op}), lastOnly: true, modes: c.modes, cfg: cfg{fine: c.modes == nil}}.run(t)
		})
	}
}

func TestFlushMakesNewNamesDurable(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f", origin: "o/big"}, w("f", 0, "q"), {op: "create", name: "g"}, w("g", 0, "z"), {op: "flush"}}
	o := crashRun(t, script, upperstore.DropUnflushed, 0, 0, cfg{limit: 64})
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
		if o := crashRun(t, script, mode, 0, 0, cfg{}); o.got != `f="A\x00\x00Z"` {
			t.Errorf("mode %d: %q", mode, o.got)
		}
	}
	sweep{script: script[:2], lastOnly: true}.run(t)
}

func TestRestartToken(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f"}, w("f", 0, "AB"), {op: "flush"}, w("f", 2, strings.Repeat("c", 1<<20+5)), w("f", 0, "Z")}
	sweep{script: script, check: func(o outcome) {
		j, _ := o.matches()
		last := o.seqs[len(o.seqs)-1]
		switch {
		case j >= len(o.seqs) && o.restored.Seq() < last+2:
			t.Fatalf("seq after restart %d, want above %d for a surviving interrupted operation", o.restored.Seq(), last+1)
		case j < len(o.seqs) && o.restored.Seq() != o.seqs[j]+1 && (j > 0 || o.restored.Seq() != o.seqs[0]):
			t.Fatalf("seq after restart %d, want %d after the last replayed operation", o.restored.Seq(), o.seqs[j]+1)
		}
		if !strings.HasPrefix(o.restored.Token(), "b2:") {
			t.Fatalf("token %q has no new boot", o.restored.Token())
		}
	}}.run(t)
}

func TestCopyUpSurvivesAKillThenAFlushThenAPowerLoss(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f", origin: "o/abcd"}, {op: "flush"}, w("f", 1, "zz")}
	if o := crashRun(t, script, upperstore.KeepAll, 0, 0, cfg{}); o.got != `f="AzzD"` || o.again != o.got {
		t.Fatalf("after the kill %q, after a flush and a power loss %q", o.got, o.again)
	}
}

func TestOversizedInputsAreRefusedAndLaterRecordsSurvive(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	f, err := s.Create(root, "f", upperstore.NewNode{Kind: upperstore.KindFile})
	if err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"xattr value": s.SetXattr(f, "k", make([]byte, 3<<20)),
		"xattr name":  s.SetXattr(f, strings.Repeat("k", 300), nil),
		"entry name":  errOf(s.Create(root, strings.Repeat("n", 300), upperstore.NewNode{Kind: upperstore.KindFile})),
		"target":      errOf(s.Create(root, "l", upperstore.NewNode{Kind: upperstore.KindSymlink, Target: strings.Repeat("t", 5000)})),
	} {
		if !errors.Is(err, upperstore.ErrTooBig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := run(s, w("f", 0, "ok")); err != nil {
		t.Fatal(err)
	}
	s.Flush()
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if got := storeDump(t, openStore(t, d, "b2", 0, nil)); got != `f="ok"` {
		t.Fatalf("after the restart: %q", got)
	}
}

func errOf(_ uint64, err error) error { return err }

func TestRenameOfABaseOnlyEntryIsOneGroup(t *testing.T) {
	t.Parallel()
	sweep{script: []step{{op: "flush"}, {op: "renamebase", name: "a", to: "b", origin: "o/abcd"}}, lastOnly: true}.run(t)
	o := crashRun(t, []step{{op: "renamebase", name: "a", to: "b", origin: "o/abcd"}}, upperstore.KeepAll, 0, 0, cfg{})
	if o.got != `a=whiteout b="ABCD"` {
		t.Fatalf("got %q", o.got)
	}
}

func TestAPinnedNodeOutlivesItsRemovalUntilTheLastUnpin(t *testing.T) {
	t.Parallel()
	for name, drop := range map[string]func(s *upperstore.Store) error{
		"remove":  func(s *upperstore.Store) error { return s.Remove(root, "f", false) },
		"replace": func(s *upperstore.Store) error { return s.Rename(root, "g", root, "f", false) },
	} {
		d := upperstore.NewFakeDisk()
		s := openStore(t, d, "b1", 0, nil)
		for _, st := range []step{{op: "create", name: "f"}, {op: "create", name: "g"}, w("f", 0, "AB")} {
			if err := run(s, st); err != nil {
				t.Fatal(err)
			}
		}
		e, _ := s.Lookup(root, "f")
		if err := errors.Join(s.Pin(e.Unode), drop(s)); err != nil {
			t.Fatal(err)
		}
		if err := s.Write(e.Unode, 2, []byte("C")); err != nil {
			t.Fatalf("%s: write through a pinned node: %v", name, err)
		}
		if b, err := s.Read(e.Unode, 0, 9); err != nil || string(b) != "ABC" {
			t.Fatalf("%s: read %q, %v", name, b, err)
		}
		if err := s.Unpin(e.Unode); err != nil {
			t.Fatal(err)
		}
		if _, err := s.GetAttr(e.Unode); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s: the node survived the last unpin: %v", name, err)
		}
		d.Crash(upperstore.KeepAll, 0)
		d.Restart()
		if got := storeDump(t, openStore(t, d, "b2", 0, nil)); strings.Contains(got, "AB") {
			t.Fatalf("%s: the pinned node came back after a restart: %q", name, got)
		}
	}
}

func timerRun(t *testing.T, second time.Duration) string {
	t.Helper()
	d, clk := upperstore.NewFakeDisk(), quartz.NewMock(t)
	s := openStore(t, d, "b1", 0, clk)
	for _, st := range []step{{op: "create", name: "f"}, w("f", 0, "A")} {
		if err := run(s, st); err != nil {
			t.Fatal(err)
		}
	}
	clk.Advance(200 * time.Millisecond).MustWait(context.Background())
	if err := run(s, w("f", 1, "B")); err != nil {
		t.Fatal(err)
	}
	clk.Advance(second).MustWait(context.Background())
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	return storeDump(t, openStore(t, d, "b2", 0, nil))
}

func TestFlushTimerRearmsAfterItFires(t *testing.T) {
	t.Parallel()
	if got := timerRun(t, 199*time.Millisecond); got != `f="A"` {
		t.Errorf("before the second expiry: %q", got)
	}
	if got := timerRun(t, 200*time.Millisecond); got != `f="AB"` {
		t.Errorf("at the second expiry: %q", got)
	}
}

func TestARecordAppendedDuringAFlushIsFlushedByTheNextOne(t *testing.T) {
	t.Parallel()
	d, clk := upperstore.NewFakeDisk(), quartz.NewMock(t)
	s := openStore(t, d, "b1", 0, clk)
	if err := run(s, step{op: "create", name: "f"}); err != nil {
		t.Fatal(err)
	}
	done := false
	d.Hook(func(name string) {
		if name == upperstore.PointBeforeSegmentFsync && !done {
			done = true
			if err := run(s, w("f", 0, "X")); err != nil {
				t.Error(err)
			}
		}
	})
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	clk.Advance(200 * time.Millisecond).MustWait(context.Background())
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if got := storeDump(t, openStore(t, d, "b2", 0, nil)); got != `f="X"` {
		t.Fatalf("got %q", got)
	}
}

type flakyBase struct{ fail atomic.Bool }

func (b *flakyBase) Blob(string) (upperstore.Blob, error) { return flakyBlob{b}, nil }

type flakyBlob struct{ b *flakyBase }

func (f flakyBlob) Size() int64  { return 4 }
func (f flakyBlob) Close() error { return nil }
func (f flakyBlob) ReadAt(p []byte, off int64) (int, error) {
	if f.b.fail.Load() {
		return 0, errors.New("blob read failed")
	}
	return copy(p, "ABCD"[off:]), nil
}

func TestARetriedCopyUpMakesItsNewShardDurable(t *testing.T) {
	t.Parallel()
	d, base := upperstore.NewFakeDisk(), &flakyBase{}
	s, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: base, BaseCommit: "c1", Boot: "b1", Clock: quartz.NewMock(t)})
	if err != nil {
		t.Fatal(err)
	}
	f, err := s.Create(root, "f", upperstore.NewNode{Kind: upperstore.KindFile, Origin: "o"})
	if err != nil {
		t.Fatal(err)
	}
	base.fail.Store(true)
	if err := s.Write(f, 1, []byte("zz")); err == nil {
		t.Fatal("the copy-up of a failing blob succeeded")
	}
	base.fail.Store(false)
	if err := errors.Join(s.Write(f, 1, []byte("zz")), s.Flush()); err != nil {
		t.Fatal(err)
	}
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	s, err = upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: base, BaseCommit: "c1", Boot: "b2", Clock: quartz.NewMock(t)})
	if err != nil {
		t.Fatal(err)
	}
	if got := storeDump(t, s); got != `f="AzzD"` {
		t.Fatalf("got %q", got)
	}
}

func TestADetachedDirectoryTakesNoNamespaceChangesAndReplayStillOpens(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	dir, err := s.Create(root, "d", upperstore.NewNode{Kind: upperstore.KindDir, Mode: 0o755})
	if err != nil {
		t.Fatal(err)
	}
	mode := uint32(0o700)
	if err := errors.Join(s.Pin(dir), s.Remove(root, "d", false), s.SetAttr(dir, upperstore.AttrUpdate{Mode: &mode})); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(dir, "x", upperstore.NewNode{Kind: upperstore.KindFile}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("create in a detached directory: %v", err)
	}
	if err := s.SetOpaque(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("opaque on a detached directory: %v", err)
	}
	d.Crash(upperstore.KeepAll, 0)
	d.Restart()
	if got := storeDump(t, openStore(t, d, "b2", 0, nil)); got != "" {
		t.Fatalf("got %q", got)
	}
}

func TestCloseReturnsAFailureOfTheTimerFlush(t *testing.T) {
	t.Parallel()
	d, clk := upperstore.NewFakeDisk(), quartz.NewMock(t)
	s := openStore(t, d, "b1", 0, clk)
	if err := run(s, step{op: "create", name: "f"}); err != nil {
		t.Fatal(err)
	}
	d.CrashAt(1, upperstore.DropUnflushed, 0)
	clk.Advance(200 * time.Millisecond).MustWait(context.Background())
	if err := s.Close(); !errors.Is(err, upperstore.ErrCrashed) {
		t.Fatalf("Close answered %v", err)
	}
}

func TestRenameOfAPromotedBaseNodeLeavesAWhiteout(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f", origin: "o/abcd"}, w("f", 0, "z"), {op: "flush"}, {op: "rename", name: "f", to: "g", whiteout: true}}
	sweep{script: script, lastOnly: true}.run(t)
	if o := crashRun(t, script, upperstore.KeepAll, 0, 0, cfg{}); o.got != `f=whiteout g="zBCD"` {
		t.Fatalf("got %q", o.got)
	}
}

func TestShardOfAClosedStoreIsMadeDurableByTheNextOpen(t *testing.T) {
	t.Parallel()
	d, base := upperstore.NewFakeDisk(), &flakyBase{}
	open := func(boot string) *upperstore.Store {
		s, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: base, BaseCommit: "c1", Boot: boot, Clock: quartz.NewMock(t)})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open("b1")
	f, _ := s.Create(root, "f", upperstore.NewNode{Kind: upperstore.KindFile, Origin: "o"})
	base.fail.Store(true)
	if err := s.Write(f, 1, []byte("zz")); err == nil {
		t.Fatal("the copy-up of a failing blob succeeded")
	}
	base.fail.Store(false)
	s.Close()
	s = open("b2")
	if err := errors.Join(s.Write(f, 1, []byte("zz")), s.Flush()); err != nil {
		t.Fatal(err)
	}
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if got := storeDump(t, open("b3")); got != `f="AzzD"` {
		t.Fatalf("got %q", got)
	}
}

func TestSegmentFromAKilledRotationIsMadeDurableByTheNextOpen(t *testing.T) {
	t.Parallel()
	script := []step{{op: "create", name: "f"}, {op: "create", name: "g"}}
	probe := upperstore.NewFakeDisk()
	s := openStore(t, probe, "b1", 64, nil)
	start := len(probe.Hits())
	for _, st := range script {
		if err := run(s, st); err != nil {
			t.Fatal(err)
		}
	}
	n := slices.Index(probe.Hits()[start:], upperstore.PointBeforeDirFsync) + 1
	d := upperstore.NewFakeDisk()
	s = openStore(t, d, "b1", 64, nil)
	d.CrashAt(n, upperstore.KeepAll, 0)
	for _, st := range script {
		if err := run(s, st); err != nil {
			break
		}
	}
	d.Restart()
	s = openStore(t, d, "b2", 64, nil)
	if err := errors.Join(run(s, step{op: "create", name: "h"}), s.Flush()); err != nil {
		t.Fatal(err)
	}
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if got := storeDump(t, openStore(t, d, "b3", 64, nil)); !strings.Contains(got, `h=""`) {
		t.Fatalf("the create after the restart is lost: %q", got)
	}
}

func TestAClosedStoreRefusesMutationsAndRotation(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 64, nil)
	if err := run(s, step{op: "create", name: "f"}); err != nil {
		t.Fatal(err)
	}
	segs, _ := d.ReadDir("/u/journal")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := run(s, step{op: "create", name: "g"}); !errors.Is(err, upperstore.ErrClosed) {
		t.Fatalf("create after Close: %v", err)
	}
	if after, _ := d.ReadDir("/u/journal"); len(after) != len(segs) {
		t.Fatalf("a closed store rotated: %v", after)
	}
}

func TestAFailedOpenClosesEveryFileItOpened(t *testing.T) {
	t.Parallel()
	for _, reopen := range []bool{false, true} {
		d := upperstore.NewFakeDisk()
		if reopen {
			if err := openStore(t, d, "b1", 0, nil).Close(); err != nil {
				t.Fatal(err)
			}
		}
		d.CrashAt(1, upperstore.KeepAll, 0)
		if _, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b2", Clock: quartz.NewMock(t)}); err == nil {
			t.Fatalf("reopen %v: Open survived the crash", reopen)
		}
		if n := d.OpenFiles(); n != 0 {
			t.Errorf("reopen %v: %d files left open", reopen, n)
		}
	}
}

func TestBaseFileOfAnInterruptedOpenIsMadeDurableByTheNextOpen(t *testing.T) {
	t.Parallel()
	probe := upperstore.NewFakeDisk()
	openStore(t, probe, "b1", 0, nil)
	d := upperstore.NewFakeDisk()
	d.CrashAt(slices.Index(probe.Hits(), upperstore.PointBeforeDirFsync)+1, upperstore.KeepAll, 0)
	if _, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b1", Clock: quartz.NewMock(t)}); err == nil {
		t.Fatal("Open survived the crash")
	}
	d.Restart()
	s := openStore(t, d, "b2", 0, nil)
	if err := errors.Join(run(s, step{op: "create", name: "f"}), s.Flush()); err != nil {
		t.Fatal(err)
	}
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if got := storeDump(t, openStore(t, d, "b3", 0, nil)); got != `f=""` {
		t.Fatalf("got %q", got)
	}
}

func TestReplayChangesNothingOnAnUnreadableVersionFile(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 64, nil)
	for _, st := range []step{{op: "create", name: "f", origin: "o/abcd"}, w("f", 1, "zz"), {op: "create", name: "g"}, {op: "flush"}} {
		if err := run(s, st); err != nil {
			t.Fatal(err)
		}
	}
	d.Crash(upperstore.KeepAll, 0)
	d.Restart()
	listing := func() string {
		var out []string
		for _, dir := range []string{"/u/journal", "/u/data/00"} {
			es, _ := d.ReadDir(dir)
			out = append(out, fmt.Sprint(es))
		}
		return strings.Join(out, " ")
	}
	before := listing()
	d.FailOpen("/u/data/", errors.New("EIO"))
	if _, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b2", SegmentLimit: 64, Clock: quartz.NewMock(t)}); err == nil {
		t.Fatal("Open survived an unreadable version file")
	}
	if after := listing(); after != before {
		t.Fatalf("a failed Open changed the disk:\n%s\n%s", before, after)
	}
	d.FailOpen("", nil)
	if got := storeDump(t, openStore(t, d, "b3", 64, nil)); got != `f="AzzD" g=""` {
		t.Fatalf("after the fault is gone: %q", got)
	}
}

func TestOpenMakesEveryNewAncestorOfTheUpperDurable(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	if err := errors.Join(d.MkdirAll("/state"), d.SyncDir("/")); err != nil {
		t.Fatal(err)
	}
	opts := upperstore.Options{Disk: d, Dir: "/state/ws/upper", Base: testBase, BaseCommit: "c1", Boot: "b1", Clock: quartz.NewMock(t)}
	s, err := upperstore.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(run(s, step{op: "create", name: "f"}), s.Flush()); err != nil {
		t.Fatal(err)
	}
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	opts.Boot = "b2"
	if s, err = upperstore.Open(opts); err != nil {
		t.Fatal(err)
	}
	if got := storeDump(t, s); got != `f=""` {
		t.Fatalf("got %q", got)
	}
}

func TestFilesOverTheSizeLimitAreRefusedBeforeAnyRecord(t *testing.T) {
	t.Parallel()
	s := openStore(t, upperstore.NewFakeDisk(), "b1", 0, nil)
	f, err := s.Create(root, "f", upperstore.NewNode{Kind: upperstore.KindFile, Origin: "o/abcd"})
	if err != nil {
		t.Fatal(err)
	}
	seq, over := s.Seq(), int64(256<<20)+1
	for name, err := range map[string]error{
		"write":   s.Write(f, 256<<20, []byte("x")),
		"setattr": s.SetAttr(f, upperstore.AttrUpdate{Size: &over}),
	} {
		if !errors.Is(err, upperstore.ErrTooBig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if s.Seq() != seq {
		t.Errorf("a refused call appended records: %d to %d", seq, s.Seq())
	}
}

func TestRetriedOpenSyncsEveryDirectoryUpToTheStateRoot(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	if err := errors.Join(d.MkdirAll("/state"), d.SyncDir("/")); err != nil {
		t.Fatal(err)
	}
	opts := upperstore.Options{Disk: d, Dir: "/state/ws/upper", Root: "/state", Base: testBase, BaseCommit: "c1", Boot: "b1", Clock: quartz.NewMock(t)}
	d.FailSyncDir("/state", errors.New("EIO"))
	if _, err := upperstore.Open(opts); err == nil {
		t.Fatal("Open survived a failed sync")
	}
	d.FailSyncDir("/state", nil)
	s, err := upperstore.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(run(s, step{op: "create", name: "f"}), s.Flush()); err != nil {
		t.Fatal(err)
	}
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	opts.Boot = "b2"
	if s, err = upperstore.Open(opts); err != nil {
		t.Fatal(err)
	}
	if got := storeDump(t, s); got != `f=""` {
		t.Fatalf("got %q", got)
	}
}

type bigBase struct{}

func (bigBase) Blob(string) (upperstore.Blob, error) { return bigBlob{}, nil }

type bigBlob struct{}

func (bigBlob) Size() int64  { return 300 << 20 }
func (bigBlob) Close() error { return nil }
func (bigBlob) ReadAt([]byte, int64) (int, error) {
	return 0, errors.New("the blob was read")
}

func TestOversizeBaseFileIsRefusedBeforeItsCopyUp(t *testing.T) {
	t.Parallel()
	s, err := upperstore.Open(upperstore.Options{Disk: upperstore.NewFakeDisk(), Dir: "/u", Base: bigBase{}, BaseCommit: "c1", Boot: "b1", Clock: quartz.NewMock(t)})
	if err != nil {
		t.Fatal(err)
	}
	f, err := s.Create(root, "f", upperstore.NewNode{Kind: upperstore.KindFile, Origin: "o"})
	if err != nil {
		t.Fatal(err)
	}
	seq, size := s.Seq(), int64(1)
	for name, err := range map[string]error{
		"write":   s.Write(f, 0, []byte("x")),
		"setattr": s.SetAttr(f, upperstore.AttrUpdate{Size: &size}),
	} {
		if !errors.Is(err, upperstore.ErrTooBig) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if s.Seq() != seq {
		t.Errorf("a refused call appended records")
	}
}

func TestTheCopyUpThatFillsTheBatchMakesTheVersionFilesDurable(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ copyUps, survive int }{{1, 0}, {2, 2}} {
		d := upperstore.NewFakeDisk()
		s, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b1", Clock: quartz.NewMock(t), MaxOpenVersions: 2})
		if err != nil {
			t.Fatal(err)
		}
		for i := range c.copyUps {
			name := fmt.Sprintf("f%d", i)
			if err := run(s, step{op: "create", name: name, origin: "o/abcd"}); err != nil {
				t.Fatal(err)
			}
			if err := run(s, w(name, 1, "zz")); err != nil {
				t.Fatal(err)
			}
		}
		d.Crash(upperstore.DropUnflushed, 1)
		d.Restart()
		got := 0
		shards, _ := d.ReadDir("/u/data")
		for _, sh := range shards {
			es, _ := d.ReadDir("/u/data/" + sh.Name)
			got += len(es)
		}
		if got != c.survive {
			t.Errorf("after %d copy-ups and a power loss %d version files survive, want %d", c.copyUps, got, c.survive)
		}
	}
}

type failPoint struct {
	*upperstore.FakeDisk
	mu   sync.Mutex
	name string
}

func (d *failPoint) Point(name string) error {
	d.mu.Lock()
	hit := d.name == name
	d.mu.Unlock()
	if hit {
		return errors.New("injected failure")
	}
	return d.FakeDisk.Point(name)
}

func (d *failPoint) set(name string) {
	d.mu.Lock()
	d.name = name
	d.mu.Unlock()
}

func TestABatchSyncThatFailsFailsTheStoreForEveryLaterFlush(t *testing.T) {
	t.Parallel()
	d := &failPoint{FakeDisk: upperstore.NewFakeDisk()}
	s, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b1", Clock: quartz.NewMock(t), MaxOpenVersions: 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		if err := run(s, step{op: "create", name: name, origin: "o/abcd"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := run(s, w("a", 1, "zz")); err != nil {
		t.Fatal(err)
	}
	d.set(upperstore.PointBeforeDirFsync)
	if err := run(s, w("b", 1, "zz")); err == nil {
		t.Fatal("the copy-up that fills the batch answered nil although the sync failed")
	}
	d.set("")
	if err := s.Flush(); err == nil {
		t.Fatal("a flush after a failed batch sync answered nil, but the version file of an earlier copy-up is not durable")
	}
}

func TestACopyUpLoggedDuringAFlushHasItsVersionFileDurableBeforeTheSegmentSync(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b1", Clock: quartz.NewMock(t)})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		if err := run(s, step{op: "create", name: name, origin: "o/abcd"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := run(s, w("a", 1, "zz")); err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	d.Hook(func(name string) {
		if name == upperstore.PointBeforeSegmentFsync {
			once.Do(func() {
				if err := run(s, w("b", 1, "zz")); err != nil {
					t.Error(err)
				}
			})
		}
	})
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	d.Crash(upperstore.DropUnflushed, 1)
	d.Restart()
	got := 0
	shards, _ := d.ReadDir("/u/data")
	for _, sh := range shards {
		es, _ := d.ReadDir("/u/data/" + sh.Name)
		got += len(es)
	}
	if got != 2 {
		t.Fatalf("%d version files survive a power loss after a flush that carried two copy-up records, want 2", got)
	}
}
