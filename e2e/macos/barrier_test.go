//go:build darwin

package macos_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/majorcontext/tools/testcount"
	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/fskit"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
)

const payloadBytes = 40000

var mounts atomic.Int32

// payload has no zero byte, so a page that the kernel never delivered reads as zeros and differs at every offset.
func payload(seed byte) []byte {
	b := make([]byte, payloadBytes)
	for i := range b {
		b[i] = byte(1 + (int(seed)*31+i*7)%255)
	}
	return b
}

type mount struct {
	att  transport.Attachment
	fs   *merged.FS
	root string
}

func attach(t *testing.T, sync func() error) mount {
	t.Helper()
	const env = "MOTTE_TEST_REQUIRE_FSKIT"
	if out, _ := testcount.Command(t, "pluginkit", "-mAv", "-p", "com.apple.fskit.fsmodule").Output(); !strings.Contains(string(out), "MotteFS") {
		transporttest.SkipOrFail(t, env, "pluginkit does not list the MotteFS extension")
	}
	group := os.Getenv("MOTTE_TEST_FSKIT_GROUP")
	if group == "" {
		transporttest.SkipOrFail(t, env, "MOTTE_TEST_FSKIT_GROUP names no group container directory")
	}
	w := transporttest.NewWorkspace(t, map[string]string{"keep": "K"})
	w.StateDir = filepath.Join(filepath.Dir(w.StateDir), fmt.Sprintf("barrier%d-%d", os.Getpid(), mounts.Add(1)))
	att, err := fskit.New(fskit.Options{GroupDir: group, SyncFS: sync}).Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := att.Detach(context.Background()); err != nil {
			t.Errorf("detach: %v", err)
		}
	})
	return mount{att: att, fs: att.(interface{ FS() *merged.FS }).FS(), root: att.Path()}
}

// readThroughDaemon reads a file of the merged view, not of the mount.
func (m mount) readThroughDaemon(t *testing.T, name string) []byte {
	t.Helper()
	e, err := m.fs.Lookup(t.Context(), merged.RootHandle, name)
	if err != nil {
		t.Fatalf("%s: the daemon has no such file: %v", name, err)
	}
	b, err := m.fs.Read(t.Context(), e.Handle, 0, int(e.Size))
	if err != nil {
		t.Fatalf("%s: read through the daemon: %v", name, err)
	}
	return b
}

func (m mount) token(t *testing.T) string {
	t.Helper()
	tok, err := m.att.Token(nil)
	if err != nil {
		t.Fatal(err)
	}
	return tok.String("")
}

// holders keeps every descriptor, mapping and process of a case alive until the check ends, so that nothing
// closes a file and nothing unmaps a page before the barrier ran.
type holders struct{ undo []func() }

func (h *holders) add(f func()) { h.undo = append(h.undo, f) }

func (h *holders) release() {
	for i := len(h.undo) - 1; i >= 0; i-- {
		h.undo[i]()
	}
	h.undo = nil
}

func mustf(t *testing.T, err error, format string, a ...any) {
	t.Helper()
	if err != nil {
		t.Fatalf(format+": %v", append(a, err)...)
	}
}

func unclosedWrite(t *testing.T, h *holders, path string, want []byte) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	mustf(t, err, "open %s", path)
	h.add(func() { f.Close() })
	_, err = f.Write(want)
	mustf(t, err, "write %s", path)
}

// otherProcess starts a shell that runs script with the file as $1, gives it stdin, and returns when the script has
// printed "ready". The shell lives until its input closes.
func otherProcess(t *testing.T, h *holders, script, path string, stdin []byte) {
	cmd := testcount.Command(t, "/bin/sh", "-c", script, "sh", path)
	in, err := cmd.StdinPipe()
	mustf(t, err, "stdin")
	out, err := cmd.StdoutPipe()
	mustf(t, err, "stdout")
	mustf(t, cmd.Start(), "start the other process")
	h.add(func() { in.Close(); cmd.Wait() })
	_, err = in.Write(stdin)
	mustf(t, err, "feed the other process")
	line := make([]byte, 6)
	if _, err := io.ReadFull(out, line); err != nil || string(line) != "ready\n" {
		t.Fatalf("the other process answered %q, %v, want ready", line, err)
	}
}

func TestMain(m *testing.M) {
	if path := os.Getenv("MOTTE_BARRIER_MAP"); path != "" {
		os.Exit(mapHelper(path))
	}
	os.Exit(testcount.Run(m))
}

// words is a payload of 8-byte big-endian words that all hold n. A page that the kernel never delivered reads as
// zeros, and a page of an older rewrite holds a smaller n.
func words(n uint64) []byte {
	b := make([]byte, payloadBytes)
	for i := 0; i < payloadBytes; i += 8 {
		binary.BigEndian.PutUint64(b[i:], n)
	}
	return b
}

// clock reads CLOCK_MONOTONIC in nanoseconds, which every process of the machine shares.
func clock() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		panic(err)
	}
	return ts.Nano()
}

// mapHelper maps path with MAP_SHARED and never calls msync or munmap. A page fault of the daemon's own process
// would wait for the daemon, which a stop of the Go runtime can then never serve, so the mapping lives in a process of
// its own. With MOTTE_BARRIER_STATIC set it writes payload 2 once and prints "ready". Otherwise the mapping starts as
// words(0), the helper prints "ready", and after it reads "go" it copies words(1), words(2) and so on over the
// mapping, and prints "copy N START END" after each, with the clock before and after the copy. After it reads "stop"
// it finishes the copy that runs, prints "final N" and keeps the mapping until its input closes. The file stays open
// until the helper exits, because a close of the file can flush the mapped pages.
func mapHelper(path string) int {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err == nil {
		err = f.Truncate(payloadBytes)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer runtime.KeepAlive(f)
	mapping, err := syscall.Mmap(int(f.Fd()), 0, payloadBytes, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	static := os.Getenv("MOTTE_BARRIER_STATIC") != ""
	if static {
		copy(mapping, payload(2))
	} else {
		copy(mapping, words(0))
	}
	fmt.Println("ready")
	commands := bufio.NewScanner(os.Stdin)
	if static || !commands.Scan() || commands.Text() != "go" {
		for commands.Scan() {
		}
		return 0
	}
	stop := make(chan struct{})
	go func() {
		if commands.Scan() {
			close(stop)
		}
		for commands.Scan() {
		}
		runtime.KeepAlive(f)
		os.Exit(0)
	}()
	for n := uint64(1); ; n++ {
		start := clock()
		copy(mapping, words(n))
		fmt.Println("copy", n, start, clock())
		select {
		case <-stop:
			fmt.Println("final", n)
			select {}
		default:
		}
		time.Sleep(time.Millisecond) //lint:allow wallclock pacing of a helper process, which no synctest bubble reaches
	}
}

// copyRecord is one copy of the helper: its number and the clock before and after it.
type copyRecord struct {
	n          uint64
	start, end int64
}

// mapper is the test side of a mapping process.
type mapper struct {
	in      io.Writer
	started chan struct{}
	final   chan uint64

	mu     sync.Mutex
	copies []copyRecord
}

// mapProcess starts the helper on path and returns after it printed "ready". A static helper writes payload 2 and
// never rewrites.
func mapProcess(t *testing.T, h *holders, path string, static bool) *mapper {
	cmd := testcount.Command(t, os.Args[0])
	cmd.Env = append(os.Environ(), "MOTTE_BARRIER_MAP="+path)
	if static {
		cmd.Env = append(cmd.Env, "MOTTE_BARRIER_STATIC=1")
	}
	in, err := cmd.StdinPipe()
	mustf(t, err, "stdin")
	out, err := cmd.StdoutPipe()
	mustf(t, err, "stdout")
	cmd.Stderr = os.Stderr
	mustf(t, cmd.Start(), "start the mapping process")
	h.add(func() { in.Close(); cmd.Wait() })
	lines := bufio.NewScanner(out)
	if !lines.Scan() || lines.Text() != "ready" {
		t.Fatalf("the mapping process did not print ready: %v", lines.Err())
	}
	m := &mapper{in: in, started: make(chan struct{}), final: make(chan uint64, 1)}
	go func() {
		var once sync.Once
		for lines.Scan() {
			var kind string
			var r copyRecord
			if _, err := fmt.Sscan(lines.Text(), &kind, &r.n, &r.start, &r.end); kind == "copy" && err == nil {
				m.mu.Lock()
				m.copies = append(m.copies, r)
				m.mu.Unlock()
				once.Do(func() { close(m.started) })
			} else if kind == "final" {
				m.final <- r.n
			}
		}
	}()
	return m
}

// rewrite starts the rewrites and returns after the first copy completed.
func (m *mapper) rewrite(t *testing.T) {
	t.Helper()
	_, err := io.WriteString(m.in, "go\n")
	mustf(t, err, "start the rewrites")
	<-m.started
}

// window runs f and returns the clock before and after it.
func window(f func()) (begin, end int64) {
	begin = clock()
	f()
	return begin, clock()
}

// stop ends the rewrites and returns the number of the last copy, which is also the last one that started. Every
// line of a copy precedes the line "final", so the copies are complete after it.
func (m *mapper) stop(t *testing.T) uint64 {
	t.Helper()
	_, err := io.WriteString(m.in, "stop\n")
	mustf(t, err, "stop the rewrites")
	return <-m.final
}

// owed is the number of the last copy that completed before begin, and it fails the test unless a copy both started
// and completed inside the window. The clock is the one of the helper, so the pipe delays nothing. Call it after stop.
func (m *mapper) owed(t *testing.T, begin, end int64) uint64 {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	var owed uint64
	inside := false
	for _, c := range m.copies {
		if c.end < begin {
			owed = max(owed, c.n)
		}
		inside = inside || (c.start >= begin && c.end <= end)
	}
	if !inside {
		t.Fatalf("no copy started and completed while the barrier ran, between %d and %d", begin, end)
	}
	if owed == 0 {
		t.Fatal("no copy completed before the barrier began")
	}
	return owed
}

// requireRewrite fails unless every word of got is from copy owed or a later one, and from copy last or an earlier
// one. A word of zero is the mapping before the first copy.
func requireRewrite(t *testing.T, name string, got []byte, owed, last uint64) {
	t.Helper()
	if len(got) != payloadBytes {
		t.Fatalf("%s: %d bytes, want %d", name, len(got), payloadBytes)
	}
	for i := 0; i < len(got); i += 8 {
		if n := binary.BigEndian.Uint64(got[i:]); n < owed || n > last {
			t.Fatalf("%s: the word at %d holds copy %d, want a copy from %d to %d", name, i, n, owed, last)
		}
	}
}

// startWriters leaves every kind of unsynced write in place under root and returns the payload of each file. The
// writers stay open until h is released.
func startWriters(t *testing.T, h *holders, root string) (want map[string][]byte) {
	want = map[string][]byte{}
	put := func(name string, b []byte) string { want[name] = b; return filepath.Join(root, name) }

	unclosedWrite(t, h, put("unclosed", payload(1)), want["unclosed"])
	mapProcess(t, h, put("mapped", payload(2)), true)
	secondPath := put("second-process", payload(3))
	otherProcess(t, h, `exec 3>"$1"; head -c 40000 >&3; echo ready; cat >/dev/null`, secondPath, want["second-process"])
	heldPath := put("held-open", payload(4))
	mustf(t, os.WriteFile(heldPath, nil, 0o644), "create %s", heldPath)
	otherProcess(t, h, `exec 3<>"$1"; echo ready; cat >/dev/null`, heldPath, nil)
	f, err := os.OpenFile(heldPath, os.O_WRONLY, 0)
	mustf(t, err, "open %s", heldPath)
	h.add(func() { f.Close() })
	_, err = f.Write(want["held-open"])
	mustf(t, err, "write %s", heldPath)

	overwritten := put("overwritten", payload(9))
	of, err := os.OpenFile(overwritten, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	mustf(t, err, "open %s", overwritten)
	h.add(func() { of.Close() })
	for seed := byte(5); seed <= 9; seed++ {
		_, err = of.WriteAt(payload(seed), 0)
		mustf(t, err, "overwrite %s", overwritten)
	}

	return want
}

// TestBarrier is the release gate of the sync(2) barrier: after Barrier returns, every write that returned before
// the call is in the daemon, byte for byte, and no write arrives later. Nothing here closes, syncs or unmaps a
// file before the barrier.
func TestBarrier(t *testing.T) {
	m := attach(t, nil)
	var h holders
	defer h.release()
	want := startWriters(t, &h, m.root)
	mustf(t, m.att.Barrier(t.Context()), "barrier")
	tokenAtBarrier := m.token(t)
	for name, b := range want {
		if got := m.readThroughDaemon(t, name); !bytes.Equal(got, b) {
			t.Errorf("%s: the daemon holds %d bytes that differ from the payload at offset %d", name, len(got), firstDiff(got, b))
		}
	}
	changes, _, err := m.att.Changes(t.Context())
	mustf(t, err, "changes")
	sizes := map[string]int64{}
	for _, c := range changes {
		sizes[c.Path] = c.Size
	}
	for name, b := range want {
		if sizes[name] != int64(len(b)) {
			t.Errorf("%s: the changes name %d bytes, want %d", name, sizes[name], len(b))
		}
	}

	h.release()
	mustf(t, m.att.Barrier(t.Context()), "second barrier")
	if after := m.token(t); after != tokenAtBarrier {
		t.Errorf("a write reached the daemon after the barrier returned: token %q became %q", tokenAtBarrier, after)
	}
}

// TestBarrierMappedPageWrittenAgain rewrites a mapped page in a loop while the barrier runs. The helper stamps each
// copy with the clock, and the test requires a copy that started and completed inside the barrier. Every word that
// the daemon holds after the barrier is from a copy that had completed before it began, or a later one, and from no
// copy that the helper never started. After the rewrites stop, a second barrier gives the last copy exactly.
func TestBarrierMappedPageWrittenAgain(t *testing.T) {
	m := attach(t, nil)
	var h holders
	defer h.release()
	rewriter := mapProcess(t, &h, filepath.Join(m.root, "again"), false)
	rewriter.rewrite(t)
	begin, end := window(func() { mustf(t, m.att.Barrier(t.Context()), "barrier") })
	got := m.readThroughDaemon(t, "again")
	last := rewriter.stop(t)
	requireRewrite(t, "again", got, rewriter.owed(t, begin, end), last)
	mustf(t, m.att.Barrier(t.Context()), "second barrier")
	if got := m.readThroughDaemon(t, "again"); !bytes.Equal(got, words(last)) {
		t.Fatalf("again: after the last copy %d the daemon differs at offset %d", last, firstDiff(got, words(last)))
	}
}

// TestBarrierWithRacingWriters runs writers that never close a file while the barrier runs. Each write carries its
// sequence number. A write that returned before the barrier began has its number in the daemon after the barrier
// returned, or a later one.
func TestBarrierWithRacingWriters(t *testing.T) {
	m := attach(t, nil)
	const writers = 8
	var stop atomic.Bool
	var wg sync.WaitGroup
	t.Cleanup(func() {
		stop.Store(true)
		wg.Wait()
	})
	done := make([]atomic.Uint64, writers)
	for i := range writers {
		path := filepath.Join(m.root, fmt.Sprintf("racer%d", i))
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		mustf(t, err, "open %s", path)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer f.Close()
			buf := make([]byte, 4096)
			for seq := uint64(1); !stop.Load(); seq++ {
				binary.BigEndian.PutUint64(buf, seq)
				if _, err := f.WriteAt(buf, 0); err != nil {
					t.Errorf("racer %d: %v", i, err)
					return
				}
				done[i].Store(seq)
			}
		}()
	}
	for round := range 5 {
		owed := make([]uint64, writers)
		for i := range owed {
			owed[i] = done[i].Load()
		}
		mustf(t, m.att.Barrier(t.Context()), "barrier %d", round)
		for i := range owed {
			got := m.readThroughDaemon(t, fmt.Sprintf("racer%d", i))
			if len(got) < 8 {
				if owed[i] > 0 {
					t.Errorf("round %d, racer %d: the daemon holds %d bytes, but write %d returned before the barrier", round, i, len(got), owed[i])
				}
				continue
			}
			if seq := binary.BigEndian.Uint64(got); seq < owed[i] {
				t.Errorf("round %d, racer %d: the daemon holds write %d, but write %d returned before the barrier", round, i, seq, owed[i])
			}
		}
	}
}

func firstDiff(a, b []byte) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}
