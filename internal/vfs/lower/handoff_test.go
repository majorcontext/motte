//go:build linux

package lower

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

func seqpacketPair(t *testing.T) (a, b *net.UnixConn) {
	t.Helper()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_SEQPACKET|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Skipf("no seqpacket socketpair: %v", err)
	}
	conns := make([]*net.UnixConn, 2)
	for i, fd := range fds {
		f := os.NewFile(uintptr(fd), "pair")
		c, err := net.FileConn(f)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = c.(*net.UnixConn)
		t.Cleanup(func() { _ = conns[i].Close() })
	}
	return conns[0], conns[1]
}

func logVFS(t *testing.T, rt *rawTree, path string) *rawFS {
	t.Helper()
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8, NodeLog: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	b, _, err := v.newRaw(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func attr(t *testing.T, s *side, id uint64) fuse.AttrOut {
	t.Helper()
	var out fuse.AttrOut
	if st := s.fs.GetAttr(nil, &fuse.GetAttrIn{InHeader: hdr(id)}, &out); st != fuse.OK {
		t.Fatalf("%s: GetAttr(%d) = %v", s.name, id, st)
	}
	return out
}

func TestAHandoffMovesTheBridgeOverASocketpair(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	logPath := filepath.Join(t.TempDir(), "nodes.log")
	ob := logVFS(t, rt, logPath)
	old := &side{name: "old", fs: ob, ids: map[string]uint64{"": 1}}
	paths := []string{"README", "sub", "sub/a.txt", "sub/deep", "sub/deep/b.txt", "many", "many/f299"}
	old.walk(t, paths)
	var of fuse.OpenOut
	old.fs.Open(nil, &fuse.OpenIn{InHeader: hdr(old.ids["README"])}, &of)
	dirFh := old.openDir("many")
	_, _, cookie := old.page("many", dirFh, 0, 512, false)
	if cookie == 0 {
		t.Fatal("the first page of the directory is empty")
	}

	state, err := ob.snapshot(fuse.Profile{KernelRequest: []byte("req"), Reply: []byte("rep"), MaxWrite: 1 << 20, PageSize: 4096})
	if err != nil {
		t.Fatal(err)
	}
	blob, err := state.marshal()
	if err != nil {
		t.Fatal(err)
	}
	logFile, err := os.OpenFile(logPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	a, b := seqpacketPair(t)
	sent := make(chan error, 1)
	go func() { sent <- sendHandoff(a, []int{int(logFile.Fd())}, blob) }()
	files, got, err := recvHandoff(b, 1, 1)
	if err != nil || <-sent != nil {
		t.Fatalf("transfer: %v", err)
	}
	defer files[0].Close()
	if !bytes.Equal(got, blob) {
		t.Fatal("the state changed on the way")
	}
	ns, err := parseHandoffState(got)
	if err != nil {
		t.Fatal(err)
	}
	l, tbl, err := adoptNodeLog(files[0], ns, nil)
	if err != nil {
		t.Fatal(err)
	}
	nb := newRawFS(rt.open(t, ""), time.Hour, nil)
	if err := nb.restore(t.Context(), ns, tbl, l); err != nil {
		t.Fatal(err)
	}
	nw := &side{name: "new", fs: nb, ids: map[string]uint64{"": 1}}
	for _, p := range paths {
		nw.ids[p] = old.ids[p]
		if attr(t, nw, old.ids[p]) != attr(t, old, old.ids[p]) {
			t.Errorf("GetAttr of %s differs after the handoff", p)
		}
	}
	buf := make([]byte, 64)
	r, st := nw.fs.Read(nil, &fuse.ReadIn{InHeader: hdr(old.ids["README"]), Fh: of.Fh, Size: 64}, buf)
	if data, _ := r.Bytes(buf); st != fuse.OK || string(data) != "hello readme\n" {
		t.Errorf("read through the moved handle = %q, %v", data, st)
	}
	if f := nb.files[of.Fh]; f == nil || f.h == nil {
		t.Error("the moved handle did not open its blob again")
	}
	_, want, _ := old.page("many", dirFh, cookie, 1<<16, false)
	if _, have, _ := nw.page("many", dirFh, cookie, 1<<16, false); len(have) == 0 || len(have) != len(want) || have[0].name != want[0].name {
		t.Errorf("the listing from cookie %d gives %d entries starting %v, want %d starting %v", cookie, len(have), have, len(want), want[0].name)
	}
	if st, e := nw.lookup("sub/deep", "b.txt"); st != fuse.OK || e.NodeId != old.ids["sub/deep/b.txt"] {
		t.Errorf("lookup under a rebuilt directory = %v, %d, want %d", st, e.NodeId, old.ids["sub/deep/b.txt"])
	}
	before := tbl.Len()
	nw.walk(t, []string{"empty"})
	data, _ := os.ReadFile(logPath)
	if _, rep, err := nodeid.Replay(data); err != nil || rep.Len() != before+1 {
		t.Errorf("the log has %d directories after a new one on the new side (err %v), want %d", rep.Len(), err, before+1)
	}
	if nw.fs.(*rawFS).nextFh != ob.nextFh {
		t.Errorf("the next handle is %d, want %d", nw.fs.(*rawFS).nextFh, ob.nextFh)
	}
}

func TestAHandoffStateIsStrict(t *testing.T) {
	t.Parallel()
	s := &handoffState{Records: 3, End: 90, NextFh: 9, Files: []handoffFile{{Fh: 1, ID: 4}, {Fh: 7, ID: 2}}}
	s.Profile = fuse.Profile{KernelRequest: []byte("q"), Reply: []byte("r"), MaxWrite: 5, PageSize: 6}
	good, err := s.marshal()
	if err != nil {
		t.Fatal(err)
	}
	if back, err := parseHandoffState(good); err != nil || len(back.Files) != 2 || back.Files[1] != s.Files[1] || back.End != 90 || back.Profile.MaxWrite != 5 {
		t.Fatalf("round trip = %+v, %v", back, err)
	}
	reseal := func(body []byte) []byte {
		return binary.LittleEndian.AppendUint32(append([]byte(nil), body...), crc32.Checksum(body, handoffCRC))
	}
	body := good[:len(good)-4]
	version := append([]byte(nil), body...)
	version[len(handoffBlobMagic)]++
	magic := append([]byte(nil), body...)
	magic[0] ^= 1
	noFiles := &handoffState{Profile: s.Profile}
	nb, err := noFiles.marshal()
	if err != nil {
		t.Fatal(err)
	}
	over := bytes.Replace(body, []byte{1, 'q', 1, 'r'}, append([]byte{1, 'q'}, append(binary.AppendUvarint(nil, maxHandoffBlob), bytes.Repeat([]byte{'r'}, maxHandoffBlob)...)...), 1)
	flip := append([]byte(nil), good...)
	flip[len(good)/2] ^= 1
	for name, p := range map[string][]byte{
		"empty":      nil,
		"crc":        flip,
		"magic":      reseal(magic),
		"version":    reseal(version),
		"truncated":  reseal(body[:len(body)-5]),
		"trailing":   reseal(append(append([]byte(nil), body...), 0)),
		"over limit": reseal(over),
		"many files": reseal(binary.AppendUvarint(nb[:len(nb)-5], 1<<40)),
	} {
		if _, err := parseHandoffState(p); !errors.Is(err, ErrHandoffState) {
			t.Errorf("%s: parse returned %v, want ErrHandoffState", name, err)
		}
	}
	big := &handoffState{Files: make([]handoffFile, maxHandoffBlob/4)}
	for i := range big.Files {
		big.Files[i] = handoffFile{Fh: uint64(i + 1<<20), ID: uint64(i + 1<<20)}
	}
	if _, err := big.marshal(); !errors.Is(err, ErrHandoffTooLarge) {
		t.Errorf("marshal of %d handles returned %v, want ErrHandoffTooLarge", len(big.Files), err)
	}
}

func TestAHandoffStateIsRefusedWithAnotherNodeLog(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	dir := t.TempDir()
	mk := func(name string) (*rawFS, *os.File) {
		p := filepath.Join(dir, name)
		b := logVFS(t, rt, p)
		(&side{fs: b, ids: map[string]uint64{"": 1}}).walk(t, []string{"sub"})
		f, err := os.OpenFile(p, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return b, f
	}
	ob, ofile := mk("a.log")
	_, other := mk("b.log")
	s, err := ob.snapshot(fuse.Profile{})
	if err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(other.Name())
	if _, _, err := adoptNodeLog(other, s, nil); !errors.Is(err, ErrHandoffLog) {
		t.Fatalf("a state met a log of another connection: %v, want ErrHandoffLog", err)
	}
	if after, _ := os.ReadFile(other.Name()); !bytes.Equal(before, after) {
		t.Fatal("a refused log was changed")
	}
	s.Records++
	if _, _, err := adoptNodeLog(ofile, s, nil); !errors.Is(err, ErrHandoffLog) {
		t.Fatalf("a state that expects more records than the log holds: %v, want ErrHandoffLog", err)
	}
	s.Records--
	s.End++
	again, err := os.OpenFile(ofile.Name(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = again.Close() })
	if _, _, err := adoptNodeLog(again, s, nil); !errors.Is(err, ErrHandoffLog) {
		t.Fatalf("a state that expects another end of the log: %v, want ErrHandoffLog", err)
	}
}

func TestAHandoffStateWithTwoFilesOnOneHandleIsRefused(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	p := filepath.Join(t.TempDir(), "a.log")
	old := &side{fs: logVFS(t, rt, p), ids: map[string]uint64{"": 1}}
	old.walk(t, []string{"README"})
	s, err := old.fs.(*rawFS).snapshot(fuse.Profile{})
	if err != nil {
		t.Fatal(err)
	}
	s.NextFh = 5
	id := old.ids["README"]
	s.Files = []handoffFile{{Fh: 2, ID: id}, {Fh: 3, ID: id}}
	nb := newRawFS(rt.open(t, ""), time.Hour, nil)
	if err := nb.restore(t.Context(), s, nodeid.NewTable(nil), nil); err != nil {
		t.Fatalf("restore with distinct handles returned %v", err)
	}
	s.Files[1].Fh = 2
	if err := nb.restore(t.Context(), s, nodeid.NewTable(nil), nil); !errors.Is(err, ErrHandoffState) {
		t.Fatalf("restore with a handle twice returned %v, want ErrHandoffState", err)
	}
}
