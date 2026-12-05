package fskit_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/transport/direct"
	"github.com/majorcontext/motte/internal/vfs/transport/fskit"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

var baseLeaves = map[string]string{"a": "A", "b": "B", "f": "F", "g": "G", "d/x": "X", "e/y": "Y"}

type fault int32

const (
	healthy fault = iota
	diskFull
	flushFails
)

type faultDisk struct {
	upperstore.Disk
	mode atomic.Int32
	// failAt fails every segment flush from the failAt-th on. Zero never fails.
	failAt, syncs atomic.Int32
}

func (d *faultDisk) Point(name string) error {
	if name == upperstore.PointBeforeSegmentFsync {
		if n, at := d.syncs.Add(1), d.failAt.Load(); at > 0 && n >= at {
			return errors.New("injected flush failure")
		}
	}
	switch fault(d.mode.Load()) {
	case diskFull:
		if name == upperstore.PointBeforeAppend {
			return syscall.ENOSPC
		}
	case flushFails:
		if name == upperstore.PointBeforeSegmentFsync {
			return errors.New("injected flush failure")
		}
	}
	return d.Disk.Point(name)
}

type daemon struct {
	t    *testing.T
	fs   *merged.FS
	att  *direct.Attachment
	srv  *fskit.Server
	disk *faultDisk
	sock string
	// big receives when the server starts to write a frame of 1 MiB or more.
	big chan struct{}
}

type spyListener struct {
	net.Listener
	big chan struct{}
}

func (l spyListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	return spyConn{c, l.big}, err
}

type spyConn struct {
	net.Conn
	big chan struct{}
}

func (c spyConn) Write(p []byte) (int, error) {
	if len(p) >= 1<<20 {
		select {
		case c.big <- struct{}{}:
		default:
		}
	}
	return c.Conn.Write(p)
}

func startDaemon(t *testing.T, hook func(merged.Point)) *daemon {
	t.Helper()
	d := &daemon{t: t, disk: &faultDisk{Disk: upperstore.NewFakeDisk()}, big: make(chan struct{}, 1)}
	w := transporttest.NewWorkspace(t, baseLeaves)
	w.UID, w.GID = 1000, 1000
	w.Clock = quartz.NewMock(t)
	att, err := direct.Transport{Merged: merged.Options{Disk: d.disk, Dir: "/u", Boot: "b1", Hook: hook}}.Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	d.att = att.(*direct.Attachment)
	d.fs = d.att.FS()
	if d.srv, err = fskit.NewServer(t.Context(), d.fs, "b1"); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "fk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	d.sock = filepath.Join(dir, "s")
	l, err := net.Listen("unix", d.sock)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = d.srv.Serve(spyListener{l, d.big}); close(done) }()
	t.Cleanup(func() { d.srv.Close(); <-done })
	return d
}

func (d *daemon) dial() net.Conn {
	d.t.Helper()
	c, err := net.Dial("unix", d.sock)
	if err != nil {
		d.t.Fatal(err)
	}
	d.t.Cleanup(func() { _ = c.Close() })
	return c
}

// rawFrame builds a frame with no limit check, to send what a faulty client would.
func rawFrame(header, body []byte) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(4+len(header)+len(body)))
	b = binary.BigEndian.AppendUint32(b, uint32(len(header)))
	return append(append(b, header...), body...)
}

// client is the test side of the socket: it keeps ids, and it matches answers to requests in any order.
type client struct {
	t       *testing.T
	c       net.Conn
	next    uint64
	pending chan map[uint64]chan reply
	// ended closes when the connection no longer yields answers.
	ended chan struct{}
}

type reply struct {
	hdr  map[string]any
	body []byte
}

func newClient(t *testing.T, c net.Conn) *client {
	t.Helper()
	cl := &client{t: t, c: c, pending: make(chan map[uint64]chan reply, 1), ended: make(chan struct{})}
	cl.pending <- map[uint64]chan reply{}
	go cl.readLoop()
	return cl
}

func (cl *client) readLoop() {
	defer close(cl.ended)
	for {
		h, b, err := fskitwire.ReadFrame(cl.c)
		if err != nil {
			return
		}
		var m map[string]any
		if json.Unmarshal(h, &m) != nil {
			return
		}
		id := uint64(m["id"].(float64))
		p := <-cl.pending
		ch := p[id]
		delete(p, id)
		cl.pending <- p
		if ch != nil {
			ch <- reply{m, b}
		}
	}
}

// start sends a request and returns the channel of its answer.
func (cl *client) start(req fskitwire.Request, body []byte) <-chan reply {
	cl.t.Helper()
	p := <-cl.pending
	cl.next++
	req.ID = cl.next
	ch := make(chan reply, 1)
	p[req.ID] = ch
	cl.pending <- p
	h, err := json.Marshal(req)
	if err == nil {
		err = fskitwire.WriteFrame(cl.c, h, body)
	}
	if err != nil {
		cl.t.Fatal(err)
	}
	return ch
}

func (cl *client) call(req fskitwire.Request, body []byte) reply {
	cl.t.Helper()
	return wait(cl.t, cl.start(req, body))
}

func (cl *client) ok(req fskitwire.Request, body []byte) reply {
	cl.t.Helper()
	r := cl.call(req, body)
	if e, bad := r.hdr["err"]; bad {
		cl.t.Fatalf("%s answers %v %v", req.Op, e, r.hdr["msg"])
	}
	return r
}

func (cl *client) hello() {
	cl.t.Helper()
	cl.ok(fskitwire.Request{Op: fskitwire.OpHello, Proto: 1, API: "v2"}, nil)
}

func (r reply) node() uint64 { return uint64(r.hdr["node"].(float64)) }

// wait returns the answer of a request, and fails the test when none comes.
func wait(t *testing.T, ch <-chan reply) reply {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	select {
	case r := <-ch:
		return r
	case <-ctx.Done():
		t.Fatal("no answer")
		return reply{}
	}
}

func attrOf(r reply) map[string]any { return r.hdr["attr"].(map[string]any) }

func name(s string) []byte { return []byte(s) }
