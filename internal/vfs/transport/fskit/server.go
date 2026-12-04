// Package fskit is the macOS mount transport. A server on a unix socket serves merged.FS to the Swift module that
// FSKit starts, and the transport mounts the volume with mount(8).
package fskit

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/merged"
)

// maxInFlight bounds the requests that one connection runs at once, so a client cannot hold 8 MiB bodies without
// limit.
const maxInFlight = 32

// Server serves one merged.FS to the connections of a listener.
type Server struct {
	fs     *merged.FS
	boot   string
	rootID uint64

	mu     sync.Mutex
	conns  map[*conn]struct{}
	ln     net.Listener
	closed bool
	live   int
	hellos int
	change chan struct{}
	wg     sync.WaitGroup
	dirs   dirState
}

func NewServer(ctx context.Context, fs *merged.FS, boot string) (*Server, error) {
	root, err := fs.GetAttr(ctx, merged.RootHandle)
	if err != nil {
		return nil, err
	}
	return &Server{fs: fs, boot: boot, rootID: root.FileID, conns: map[*conn]struct{}{}, change: make(chan struct{}, 1), dirs: newDirState()}, nil
}

// Live is the number of connections that completed hello.
func (s *Server) Live() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live
}

// Changes receives a value after Live changed. Values coalesce, so a reader asks Live again.
func (s *Server) Changes() <-chan struct{} { return s.change }

// Hellos is the number of connections that ever completed hello.
func (s *Server) Hellos() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hellos
}

func (s *Server) liveDelta(d int) {
	s.mu.Lock()
	s.live += d
	if d > 0 {
		s.hellos++
	}
	s.mu.Unlock()
	select {
	case s.change <- struct{}{}:
	default:
	}
}

// Serve accepts connections on l until Close, and closes l. It returns nil after Close.
func (s *Server) Serve(l net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = l.Close()
		return nil
	}
	s.ln = l
	s.mu.Unlock()
	for {
		nc, err := l.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed {
				return nil
			}
			return err
		}
		c := newConn(s, nc)
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = nc.Close()
			return nil
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.wg.Done()
			c.run()
		}()
	}
}

// Close stops the listener, ends every connection and returns after each has dropped its handles.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	if s.ln != nil {
		_ = s.ln.Close()
	}
	for c := range s.conns {
		_ = c.nc.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

type conn struct {
	s   *Server
	nc  net.Conn
	ctx context.Context
	end context.CancelFunc
	sem chan struct{}
	wg  sync.WaitGroup
	wmu sync.Mutex

	mu    sync.Mutex
	items map[merged.Handle]item
	live  bool
}

func newConn(s *Server, nc net.Conn) *conn {
	ctx, end := context.WithCancel(context.Background())
	c := &conn{s: s, nc: nc, ctx: ctx, end: end, sem: make(chan struct{}, maxInFlight), items: map[merged.Handle]item{}}
	c.items[merged.RootHandle] = item{id: s.rootID, typ: fskitwire.TypeDir, parent: 1}
	return c
}

func (c *conn) run() {
	defer c.finish()
	r := bufio.NewReaderSize(c.nc, 64<<10)
	hello := false
	for {
		hdr, body, err := fskitwire.ReadFrame(r)
		if err != nil && !errors.Is(err, fskitwire.ErrBodyTooLarge) {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, net.ErrClosed) {
				c.send(0, fail(0, fskitwire.EINVAL, err.Error()), nil)
			}
			return
		}
		var req fskitwire.Request
		switch jerr := json.Unmarshal(hdr, &req); {
		case jerr != nil:
			c.send(0, fail(0, fskitwire.EINVAL, "the header is no request: "+jerr.Error()), nil)
		case err != nil:
			c.send(req.ID, fail(req.ID, fskitwire.EINVAL, err.Error()), nil)
		case req.Op == fskitwire.OpHello:
			var a any = c.hello(req)
			if _, ok := a.(fskitwire.HelloAnswer); ok && !hello {
				hello = true
				c.live = true
				c.s.liveDelta(1)
			}
			c.send(req.ID, a, nil)
		case !hello:
			c.send(req.ID, fail(req.ID, fskitwire.EINVAL, "the first request must be hello"), nil)
		default:
			c.sem <- struct{}{}
			c.wg.Add(1)
			go func() {
				defer func() { <-c.sem; c.wg.Done() }()
				a, out := c.dispatch(req, body)
				c.send(req.ID, a, out)
			}()
		}
	}
}

// finish ends a connection: it waits for the requests in flight, then drops every handle that the connection
// holds and the listings of those handles.
func (c *conn) finish() {
	c.end()
	_ = c.nc.Close()
	c.wg.Wait()
	c.mu.Lock()
	hs := make([]merged.Handle, 0, len(c.items))
	for h := range c.items {
		hs = append(hs, h)
	}
	c.items = nil
	c.mu.Unlock()
	for _, h := range hs {
		c.s.fs.Forget(h)
		c.s.dirs.dropListings(h)
	}
	c.s.mu.Lock()
	delete(c.s.conns, c)
	c.s.mu.Unlock()
	if c.live {
		c.s.liveDelta(-1)
	}
}

// send writes one reply. No lock of the index or of the handle table is held: the caller has returned from them.
func (c *conn) send(id uint64, ans any, body []byte) {
	hdr, err := json.Marshal(ans)
	if err == nil {
		c.wmu.Lock()
		err = fskitwire.WriteFrame(c.nc, hdr, body)
		c.wmu.Unlock()
	}
	if errors.Is(err, fskitwire.ErrBodyTooLarge) || errors.Is(err, fskitwire.ErrFrameTooLarge) {
		c.send(id, fail(id, fskitwire.EIO, err.Error()), nil)
		return
	}
	if err != nil {
		_ = c.nc.Close()
	}
}

func (c *conn) hello(req fskitwire.Request) any {
	switch {
	case req.Proto != fskitwire.Proto:
		return fail(req.ID, fskitwire.ENOTSUP, "the daemon speaks proto 1")
	case req.API != "v1" && req.API != "v2" && req.API != "v3":
		return fail(req.ID, fskitwire.EINVAL, "api is v1, v2 or v3")
	}
	return fskitwire.HelloAnswer{ID: req.ID, Proto: fskitwire.Proto, Boot: c.s.boot, MaxFrame: fskitwire.MaxFrame, Root: uint64(merged.RootHandle)}
}

func fail(id uint64, code fskitwire.Code, msg string) fskitwire.ErrAnswer {
	return fskitwire.ErrAnswer{ID: id, Err: code, Msg: msg}
}
