//go:build linux

package linux_test

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/tools/testcount"
)

const workloadEnv = "MOTTE_E2E_WORKLOAD"

const (
	bigSizeVol  = 1 << 20
	bigChunk    = 256 << 10
	lookupNames = 400
)

func bigByte(i int) byte { return byte(i*31 + i>>10 + i/bigChunk*17) }

func bigBytes() []byte {
	b := make([]byte, bigSizeVol)
	for i := range b {
		b[i] = bigByte(i)
	}
	return b
}

type workloadReply struct {
	Err       string   `json:"err,omitempty"`
	Data      string   `json:"data,omitempty"`
	Instance  string   `json:"instance,omitempty"`
	Writes    int      `json:"writes,omitempty"`
	Reads     int      `json:"reads,omitempty"`
	GapMs     int64    `json:"gap_ms,omitempty"`
	ReadGapMs int64    `json:"read_gap_ms,omitempty"`
	WriteErr  string   `json:"write_err,omitempty"`
	ReadErr   string   `json:"read_err,omitempty"`
	Lines     int      `json:"lines,omitempty"`
	Bad       string   `json:"bad,omitempty"`
	Mounts    []string `json:"mounts,omitempty"`
}

type opStats struct {
	n      int
	maxGap time.Duration
	last   time.Time
	err    string
}

func (o *opStats) done(err error) {
	now := time.Now()
	if err != nil {
		if o.err == "" {
			o.err = err.Error()
		}
		return
	}
	o.n++
	o.maxGap = max(o.maxGap, now.Sub(o.last))
	o.last = now
}

func (o *opStats) gap() time.Duration { return max(o.maxGap, time.Since(o.last)) }

func unescapeMountinfo(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func readAtFrom(f *os.File, off int64, n int) ([]byte, error) {
	if err := unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil {
		return nil, err
	}
	buf := make([]byte, n)
	m, err := f.ReadAt(buf, off)
	if err == io.EOF {
		err = nil
	}
	return buf[:m], err
}

func checkBig(f *os.File, chunk int) error {
	got, err := readAtFrom(f, int64(chunk)*bigChunk, bigChunk)
	if err != nil {
		return err
	}
	if len(got) != bigChunk {
		return fmt.Errorf("chunk %d is %d bytes, want %d", chunk, len(got), bigChunk)
	}
	for i, c := range got {
		if c != bigByte(chunk*bigChunk+i) {
			return fmt.Errorf("chunk %d differs at byte %d", chunk, i)
		}
	}
	return nil
}

// workloadMain is the pod of a test: a process of the node mount namespace that holds descriptors on lower files, appends
// a counter to a file of the volume without a pause, and rereads a lower file with its page cache dropped and looks up
// lower names that it has not seen, in the workspace volume and in a repos volume, so that FUSE requests are in flight while the plugin of the node is replaced. The
// test drives it with one command for each line of stdin.
func workloadMain() {
	dir, ctl := os.Getenv(workloadEnv), os.Getenv(workloadEnv+"_CTL")
	var (
		mu               sync.Mutex
		lower, big, ctrf *os.File
		rep              reposHold
		wr, rd           opStats
		stop             = make(chan struct{})
		done             = make(chan struct{}, 2)
		stopped          bool
	)
	reply := func(r workloadReply) { _ = json.NewEncoder(os.Stdout).Encode(r) }
	pace := func() { time.Sleep(2 * time.Millisecond) } //lint:allow wallclock the workload paces its own operations and has no event to wait for
	run := func(step func(i int) error, st *opStats) {
		defer func() { done <- struct{}{} }()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			err := step(i)
			mu.Lock()
			st.done(err)
			mu.Unlock()
			pace()
		}
	}
	writeStep := func(i int) error {
		mu.Lock()
		n := wr.n
		mu.Unlock()
		_, err := fmt.Fprintf(ctrf, "%d\n", n)
		return err
	}
	readStep := func(i int) error {
		if err := checkBig(big, i%2); err != nil {
			return err
		}
		if rep.big != nil {
			if err := checkBig(rep.big, i%2); err != nil {
				return err
			}
		}
		if i < lookupNames {
			if _, err := os.Stat(fmt.Sprintf("%s/r%03d", dir, i)); err != nil {
				return err
			}
		}
		return nil
	}
	stats := func(reset bool) workloadReply {
		mu.Lock()
		defer mu.Unlock()
		r := workloadReply{Writes: wr.n, Reads: rd.n, GapMs: wr.gap().Milliseconds(), ReadGapMs: rd.gap().Milliseconds(), WriteErr: wr.err, ReadErr: rd.err}
		if reset {
			wr.maxGap, rd.maxGap = 0, 0
		}
		return r
	}
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		cmd, arg, _ := strings.Cut(sc.Text(), " ")
		var err error
		switch cmd {
		case "repos":
			if err = rep.open(arg); err == nil {
				reply(workloadReply{})
			}
		case "held":
			if err = rep.check(arg); err == nil {
				reply(workloadReply{})
			}
		case "open":
			if lower, err = os.Open(dir + "/hello.txt"); err != nil {
				break
			}
			if big, err = os.Open(dir + "/big.bin"); err != nil {
				break
			}
			if ctrf, err = os.OpenFile(dir+"/counter.log", os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644); err != nil {
				break
			}
			wr.last, rd.last = time.Now(), time.Now()
			go run(writeStep, &wr)
			go run(readStep, &rd)
			reply(workloadReply{})
		case "lower":
			var b []byte
			if b, err = readAtFrom(lower, 0, 64); err == nil {
				reply(workloadReply{Data: string(b)})
			}
		case "big":
			var n int
			if n, err = strconv.Atoi(arg); err == nil {
				if err = checkBig(big, n); err == nil {
					reply(workloadReply{})
				}
			}
		case "second":
			var b []byte
			if b, err = os.ReadFile(dir + "/" + arg); err == nil {
				reply(workloadReply{Data: string(b)})
			}
		case "cat":
			var b []byte
			if b, err = os.ReadFile(arg); err == nil {
				reply(workloadReply{Data: string(b)})
			}
		case "progress":
			mu.Lock()
			w0, r0 := wr.n, rd.n
			mu.Unlock()
			for deadline := time.Now().Add(30 * time.Second); ; { //lint:allow wallclock the workload waits for its own two loops
				mu.Lock()
				ok := wr.n > w0 && rd.n > r0
				mu.Unlock()
				if ok {
					reply(stats(false))
					break
				}
				if time.Now().After(deadline) {
					err = errors.New("the writer or the reader made no progress in 30 s")
					break
				}
				time.Sleep(time.Millisecond) //lint:allow wallclock the workload waits for its own two loops
			}
		case "mark":
			reply(stats(true))
		case "window":
			var ms int
			if ms, err = strconv.Atoi(arg); err == nil {
				time.Sleep(time.Duration(ms) * time.Millisecond) //lint:allow wallclock the baseline is a window of fixed length
				reply(stats(true))
			}
		case "stop":
			if !stopped {
				stopped = true
				close(stop)
				<-done
				<-done
			}
			reply(stats(false))
		case "close":
			err = errors.Join(lower.Close(), big.Close(), ctrf.Close(), rep.close())
			if err == nil {
				reply(workloadReply{})
			}
		case "verify":
			var raw []byte
			if raw, err = os.ReadFile(dir + "/counter.log"); err != nil {
				break
			}
			lines := strings.Fields(string(raw))
			r := workloadReply{Lines: len(lines)}
			for i, l := range lines {
				if l != fmt.Sprint(i) {
					r.Bad = fmt.Sprintf("line %d is %q", i, l)
					break
				}
			}
			reply(r)
		case "instance":
			var c net.Conn
			if c, err = net.DialTimeout("unix", ctl+"/ctl.sock", 20*time.Second); err != nil {
				break
			}
			_ = c.SetDeadline(time.Now().Add(20 * time.Second))
			_, _ = c.Write([]byte(`{"op":"whoami"}` + "\n"))
			var line []byte
			line, err = bufio.NewReader(c).ReadBytes('\n')
			_ = c.Close()
			if err == nil {
				var a struct{ Instance string }
				if err = json.Unmarshal(line, &a); err == nil {
					reply(workloadReply{Instance: a.Instance})
				}
			}
		case "mounts":
			var raw []byte
			if raw, err = os.ReadFile("/proc/self/mountinfo"); err != nil {
				break
			}
			r := workloadReply{}
			for _, l := range strings.Split(string(raw), "\n") {
				if f := strings.Fields(l); len(f) > 4 {
					if mp := unescapeMountinfo(f[4]); strings.HasPrefix(mp, arg) {
						r.Mounts = append(r.Mounts, mp)
					}
				}
			}
			reply(r)
		default:
			err = fmt.Errorf("unknown command %q", cmd)
		}
		if err != nil {
			reply(workloadReply{Err: cmd + ": " + err.Error()})
		}
	}
}

type workload struct {
	t   *testing.T
	cmd *exec.Cmd
	in  io.Writer
	out *bufio.Scanner
}

func startWorkload(t *testing.T, ns, dir, ctl string) *workload {
	t.Helper()
	exe, err := os.Executable()
	mustf(t, err, "the test binary")
	cmd := testcount.Command(t, "nsenter", "--mount=/proc/"+ns+"/ns/mnt", exe)
	cmd.Env = append(os.Environ(), workloadEnv+"="+dir, workloadEnv+"_CTL="+ctl)
	in, err := cmd.StdinPipe()
	mustf(t, err, "stdin")
	out, err := cmd.StdoutPipe()
	mustf(t, err, "stdout")
	var stderr strings.Builder
	cmd.Stderr = &stderr
	mustf(t, cmd.Start(), "start the workload in the node mount namespace")
	t.Cleanup(func() {
		_ = in.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if t.Failed() && stderr.Len() > 0 {
			t.Logf("the workload wrote to stderr:\n%s", stderr.String())
		}
	})
	return &workload{t: t, cmd: cmd, in: in, out: bufio.NewScanner(out)}
}

func (w *workload) call(line string) workloadReply {
	w.t.Helper()
	guard := time.AfterFunc(2*time.Minute, func() { _ = w.cmd.Process.Signal(syscall.SIGKILL) }) //lint:allow wallclock a workload that does not answer has no event
	defer guard.Stop()
	_, err := fmt.Fprintln(w.in, line)
	mustf(w.t, err, "send %q to the workload", line)
	if !w.out.Scan() {
		w.t.Fatalf("the workload ended without an answer to %q: %v", line, w.out.Err())
	}
	var r workloadReply
	mustf(w.t, json.Unmarshal(w.out.Bytes(), &r), "decode %q", w.out.Text())
	if r.Err != "" {
		w.t.Fatalf("the workload failed: %s", r.Err)
	}
	return r
}
