// Motte patch. This file is not part of upstream go-fuse. It adds a server
// that runs on an already open /dev/fuse descriptor, can start from a recorded
// FUSE_INIT exchange without reading or sending one, and can hand the
// descriptor on after it drained its requests. A Server made by NewServer
// behaves as before. It assumes a little-endian Linux host (amd64 or arm64):
// the reply and notification header checks read fields in that order.

//go:build linux && (amd64 || arm64)

package fuse

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

var pastDeadline = time.Unix(1, 0)

var errShortFrame = errors.New("fuse: short frame")

func newServerOn(fs RawFileSystem, fd int, opts *MountOptions) (*Server, error) {
	if opts != nil && (opts.SingleThreaded || opts.MaxInflightRequestBytes > 0) {
		return nil, ErrUnsupportedOption
	}
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil {
		return nil, err
	}
	if flags&unix.O_NONBLOCK == 0 {
		return nil, ErrBlockingFD
	}
	dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	if opts == nil {
		opts = &MountOptions{MaxBackground: _DEFAULT_BACKGROUND_TASKS}
	}
	o := *opts
	o.setDefaults(fs)
	o.DisableSplice = false
	readBufSize, readBufBytes, _ := requestAccountingSizes(o.MaxWrite)
	ms := &Server{
		protocolServer: protocolServer{
			fileSystem:  fs,
			retrieveTab: make(map[uint64]*retrieveCacheRequest),
			opts:        &o,
		},
		opts:       &o,
		maxReaders: 1,
		ready:      make(chan error, 1),
	}
	ms.reqPool.New = func() any {
		return &requestAlloc{request: request{cancel: make(chan struct{})}}
	}
	ms.readPool.New = func() any {
		buf := make([]byte, readBufBytes)
		return alignSlice(buf, unsafe.Sizeof(WriteIn{}), logicalBlockSize, uintptr(readBufSize))
	}
	ffd, err := ms.newFuseFD(dup)
	if err != nil {
		return nil, err
	}
	for _, d := range []time.Time{pastDeadline, {}} {
		if err := ffd.file.SetReadDeadline(d); err != nil {
			ffd.file.Close()
			return nil, ErrBlockingFD
		}
	}
	ms.fuseFD = ffd
	rc := &resumeCtl{done: make(chan struct{})}
	rc.cond = sync.NewCond(&rc.mu)
	ms.resume = rc
	ms.protocolServer.writev = refuseNotify
	ms.serving.Store(true)
	return ms, nil
}

func (ms *Server) finishNew(fd int) {
	unix.Close(fd)
	ms.fuseFD.loops.Add(1)
	ms.ready <- nil
}

// NewServerOnFD starts a server on fd, which must be an open, non-blocking
// /dev/fuse descriptor whose FUSE_INIT has not been read. It reads and answers
// FUSE_INIT and records the exchange in Profile. ctx bounds the wait for
// FUSE_INIT. On success the server holds its own reference and closes fd. On
// error the caller keeps fd; an error that wraps ErrInitConsumed means that the
// kernel request was read and cannot be read again, so the caller must abort
// or unmount the connection. Call ServeFD to serve, or CloseFD to discard.
func NewServerOnFD(ctx context.Context, fs RawFileSystem, fd int, opts *MountOptions) (*Server, error) {
	ms, err := newServerOn(fs, fd, opts)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Server, error) {
		ms.fuseFD.file.Close()
		return nil, err
	}
	file := ms.fuseFD.file
	cbDone := make(chan struct{})
	if dl, ok := ctx.Deadline(); ok {
		file.SetReadDeadline(dl)
	}
	stop := context.AfterFunc(ctx, func() {
		file.SetReadDeadline(pastDeadline)
		close(cbDone)
	})
	req, err := ms.readPolled()
	if !stop() {
		<-cbDone
	}
	file.SetReadDeadline(time.Time{})
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) && ctx.Err() != nil {
			err = ctx.Err()
		}
		if errors.Is(err, errShortFrame) {
			err = fmt.Errorf("%w: %w", ErrInitConsumed, err)
		}
		return fail(fmt.Errorf("fuse: reading FUSE_INIT: %w", err))
	}
	if op := req.inHeader().Opcode; op != _OP_INIT {
		ms.fuseFD.returnRequest(req)
		return fail(fmt.Errorf("%w: first request is opcode %d", ErrInitConsumed, op))
	}
	kernel := bytes.Clone(req.inputBuf)
	reply, err := ms.runInit(req, true, true)
	if err != nil {
		return fail(fmt.Errorf("%w: %w", ErrInitConsumed, err))
	}
	ms.resume.profile = Profile{KernelRequest: kernel, Reply: reply, MaxWrite: ms.opts.MaxWrite, PageSize: os.Getpagesize()}
	ms.finishNew(fd)
	return ms, nil
}

// ResumeServerOnFD starts a server on fd, which is already initialized, under
// profile. It reads and writes nothing for FUSE_INIT: it replays the recorded
// request into the dispatcher in memory and requires the recorded reply, the
// recorded maximum write size and the recorded page size, so a build or a host
// that would negotiate differently is refused. On success the server holds its
// own reference and closes fd; on error the caller keeps fd. No filesystem
// callback runs before ServeFD.
func ResumeServerOnFD(fs RawFileSystem, fd int, profile Profile, opts *MountOptions) (*Server, error) {
	if len(profile.KernelRequest) < int(unsafe.Sizeof(InHeader{}))+16 || len(profile.Reply) == 0 {
		return nil, errors.New("fuse: profile is incomplete")
	}
	if hdr := (*InHeader)(unsafe.Pointer(&profile.KernelRequest[0])); hdr.Opcode != _OP_INIT {
		return nil, errors.New("fuse: profile does not hold a FUSE_INIT request")
	}
	ms, err := newServerOn(fs, fd, opts)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Server, error) {
		ms.fuseFD.file.Close()
		return nil, err
	}
	if ms.opts.MaxWrite != profile.MaxWrite || os.Getpagesize() != profile.PageSize {
		return fail(errors.New("fuse: the maximum write size or the page size differs from the recorded connection"))
	}
	scratch := &requestAlloc{request: request{cancel: make(chan struct{})}}
	scratch.inputBuf = bytes.Clone(profile.KernelRequest)
	reply, err := ms.runInit(scratch, false, false)
	if err != nil {
		return fail(err)
	}
	if !bytes.Equal(reply, profile.Reply) {
		return fail(errors.New("fuse: this build answers the recorded FUSE_INIT differently from the build that served the connection"))
	}
	ms.resume.profile = Profile{
		KernelRequest: bytes.Clone(profile.KernelRequest),
		Reply:         bytes.Clone(reply),
		MaxWrite:      profile.MaxWrite,
		PageSize:      profile.PageSize,
	}
	ms.finishNew(fd)
	return ms, nil
}

func (ms *Server) runInit(req *requestAlloc, write, pooled bool) ([]byte, error) {
	if pooled {
		defer ms.fuseFD.returnRequest(req)
	}
	h, inSize, outSize, _, code := parseRequest(req.inputBuf, &ms.kernelSettings)
	if !code.Ok() {
		return nil, fmt.Errorf("fuse: FUSE_INIT does not parse: %v", code)
	}
	req.status = OK
	req.inPayload = req.inputBuf[inSize:]
	req.inputBuf = req.inputBuf[:inSize]
	req.outHeaderBuf = req.outHeaderInline[:]
	req.outDataBuf = req.outDataInline[:outSize]
	clear(req.outHeaderBuf)
	clear(req.outDataBuf)
	ms.protocolServer.handleRequest(h, &req.request)
	if !req.status.Ok() {
		return nil, fmt.Errorf("fuse: FUSE_INIT refused: %v", req.status)
	}
	reply := bytes.Clone(req.outDataBuf)
	if write {
		if err := ms.writeChecked(&req.request); err != nil {
			return nil, fmt.Errorf("fuse: writing the FUSE_INIT reply: %w", err)
		}
	}
	return reply, nil
}

// Profile returns a copy of the recorded FUSE_INIT exchange and the
// parameters that the reply depends on.
func (ms *Server) Profile() Profile {
	p := ms.resume.profile
	p.KernelRequest, p.Reply = bytes.Clone(p.KernelRequest), bytes.Clone(p.Reply)
	return p
}

// CloseFD closes the descriptor of a server that ServeFD has not started. It
// does not abort the connection while another holder has the open file.
func (ms *Server) CloseFD() error {
	rc := ms.resume
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.state != rsNew {
		return errors.New("fuse: CloseFD after ServeFD started")
	}
	rc.state = rsDead
	rc.cond.Broadcast()
	ms.fuseFD.loops.Done()
	return ms.fuseFD.close()
}

func (ms *Server) readPolled() (*requestAlloc, error) {
	r := ms.fuseFD
	r.reqMu.Lock()
	r.inflightRequestBytes += r.requestBytes()
	r.reqMu.Unlock()
	req := r.reqPool.Get().(*requestAlloc)
	dest := r.readPool.Get().([]byte)
	var n int
	var rerr error
	err := r.conn.Read(func(fd uintptr) bool {
		for {
			n, rerr = syscall.Read(int(fd), dest)
			if rerr != syscall.EINTR {
				break
			}
		}
		return rerr != syscall.EAGAIN
	})
	if err == nil {
		err = rerr
	}
	if err == nil && n == 0 {
		err = syscall.ENODEV
	}
	r.reqMu.Lock()
	defer r.reqMu.Unlock()
	if err != nil {
		r.putReadBuf(dest)
		r.putReq(req)
		return nil, err
	}
	gobbled := req.setInput(dest[:n])
	if len(req.inputBuf) < int(unsafe.Sizeof(InHeader{})) {
		r.putReadBuf(dest)
		r.putReq(req)
		return nil, errShortFrame
	}
	if !gobbled {
		r.putReadBuf(dest)
	}
	return req, nil
}

// terminalLocked ends the server. The first cause wins; a nil cause is a clean
// disconnect. It wakes every waiter and the reader.
func (ms *Server) terminalLocked(cause error) {
	rc := ms.resume
	if rc.state == rsDead || rc.state == rsQuiesced {
		return
	}
	rc.state = rsDead
	rc.cause = cause
	rc.cond.Broadcast()
	ms.fuseFD.file.SetReadDeadline(pastDeadline)
}

func (ms *Server) terminal(cause error) {
	rc := ms.resume
	rc.mu.Lock()
	ms.terminalLocked(cause)
	rc.mu.Unlock()
}

// disconnected reports, without reading, whether the kernel ended the
// connection.
func (ms *Server) disconnected() bool {
	var dead bool
	ms.fuseFD.withFD(func(fd int) {
		p := []unix.PollFd{{Fd: int32(fd)}}
		if n, err := unix.Poll(p, 0); err == nil && n > 0 && p[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0 {
			dead = true
		}
	})
	return dead
}

// watchDisconnect ends the server when the kernel aborts the connection while
// the reader is stopped, because a handler that waits only for its
// cancellation would otherwise keep a drain waiting. The returned function
// stops the watch and waits for it.
func (ms *Server) watchDisconnect() (func(), error) {
	var pipe [2]int
	makePipe := ms.resume.makePipe
	if makePipe == nil {
		makePipe = func(p []int) error { return unix.Pipe2(p, unix.O_CLOEXEC) }
	}
	if err := makePipe(pipe[:]); err != nil {
		return nil, fmt.Errorf("fuse: watching the connection: %w", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var dead bool
		var perr error
		ms.fuseFD.withFD(func(fd int) {
			p := []unix.PollFd{{Fd: int32(fd)}, {Fd: int32(pipe[0]), Events: unix.POLLIN}}
			for {
				_, err := unix.Poll(p, -1)
				if err == unix.EINTR {
					continue
				}
				perr = err
				dead = p[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLNVAL) != 0
				return
			}
		})
		switch {
		case dead:
			ms.terminal(nil)
			ms.cancelAll()
		case perr != nil:
			ms.terminal(fmt.Errorf("fuse: watching the connection: %w", perr))
			ms.cancelAll()
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			unix.Close(pipe[1])
			<-done
			unix.Close(pipe[0])
		})
	}, nil
}

// abortedAfter reports whether err came from the end of the connection and not from a live one. The kernel closes the
// reply side of an aborted connection before its poll side, so an ENOENT gets a few short retries.
func (ms *Server) abortedAfter(err error) bool {
	tries := 1
	if errors.Is(err, syscall.ENOENT) {
		tries = 5
	}
	for i := 0; i < tries; i++ {
		if ms.disconnected() {
			return true
		}
		if i < tries-1 {
			time.Sleep(2 * time.Millisecond)
		}
	}
	return false
}

// DisablePoll makes the kernel stop sending FUSE_POLL on the connection that serves mountPoint. A file of the mount
// that this process opens through the os package joins the runtime poller, and the kernel then sends FUSE_POLL to the
// server and waits for the answer while it holds the poller's epoll instance; the reader of a resumable server waits
// in that same poller, so it could never read the request. Call it once after ServeFD runs; the setting belongs to the
// connection, so a server that resumes it keeps it, and the server answers every FUSE_POLL with ENOSYS besides.
func DisablePoll(mountPoint string) error { return pollHack(mountPoint) }

// ServeFD runs the request loop with one reader. It returns nil when the
// kernel ended the connection or a DESTROY request arrived, the cause when a
// read or a reply failed (wrapping ErrUnclean for a reply), and ErrQuiesced
// after a successful Quiesce. However it ends, except by Quiesce, it cancels
// the requests, waits for them, closes its descriptor and calls OnUnmount once;
// that includes a panic or runtime.Goexit in the filesystem's Init. It calls
// Init before the first read.
func (ms *Server) ServeFD() (result error) {
	rc := ms.resume
	rc.mu.Lock()
	if rc.state != rsNew {
		rc.mu.Unlock()
		return errors.New("fuse: ServeFD called twice or after CloseFD")
	}
	rc.state = rsRunning
	rc.cond.Broadcast()
	rc.mu.Unlock()
	defer close(rc.done)
	defer func() {
		rc.mu.Lock()
		if rc.state == rsQuiesced {
			rc.mu.Unlock()
			return
		}
		if rc.state != rsDead {
			ms.terminalLocked(fmt.Errorf("%w: the reader exited unexpectedly", ErrUnclean))
		}
		rc.mu.Unlock()
		result = ms.finish()
	}()
	ms.fileSystem.Init(ms)

	for {
		rc.mu.Lock()
		if rc.state == rsDraining {
			rc.state = rsParked
			rc.cond.Broadcast()
		}
		for rc.state == rsParked {
			rc.cond.Wait()
		}
		st := rc.state
		rc.mu.Unlock()
		switch st {
		case rsQuiesced:
			ms.fuseFD.loops.Done()
			return ErrQuiesced
		case rsDead:
			return nil
		}

		req, rerr := ms.readPolled()
		if rerr != nil {
			switch {
			case errors.Is(rerr, os.ErrDeadlineExceeded):
			case rerr == syscall.ENOENT || rerr == syscall.EINTR || rerr == syscall.EAGAIN:
			case rerr == syscall.ENODEV || rerr == syscall.ECONNABORTED:
				ms.terminal(nil)
				ms.cancelAll()
			case ms.abortedAfter(rerr):
				ms.terminal(nil)
				ms.cancelAll()
			default:
				ms.opts.Logger.Printf("Failed to read from fuse conn: %v", rerr)
				ms.terminal(fmt.Errorf("fuse: reading a request: %w", rerr))
			}
			continue
		}
		rc.mu.Lock()
		rc.inflight++
		rc.mu.Unlock()
		go ms.serveOne(req)
	}
}

func (ms *Server) serveOne(req *requestAlloc) {
	rc := ms.resume
	completed := false
	defer func() {
		rc.mu.Lock()
		if !completed {
			ms.terminalLocked(fmt.Errorf("%w: a request ended without an outcome", ErrUnclean))
		}
		rc.inflight--
		rc.cond.Broadcast()
		rc.mu.Unlock()
	}()
	op := req.inHeader().Opcode
	defer ms.fuseFD.returnRequest(req)
	h, inSize, outSize, outPayloadSize, code := parseRequest(req.inputBuf, &ms.kernelSettings)
	req.request.status = code
	if !code.Ok() && code != ENOSYS {
		ms.opts.Logger.Printf("parseRequest: %v", code)
	}
	inSize = min(inSize, len(req.inputBuf))
	req.inPayload = req.inputBuf[inSize:]
	req.inputBuf = req.inputBuf[:inSize]
	req.outHeaderBuf = req.outHeaderInline[:]
	req.outDataBuf = req.outDataInline[:outSize]
	clear(req.outHeaderBuf)
	clear(req.outDataBuf)
	if outPayloadSize > 0 {
		req.outPayload = ms.buffers.AllocBuffer(uint32(outPayloadSize))
		req.bufferPoolOutputBuf = req.outPayload
	}
	if op == _OP_INTERRUPT || op == _OP_POLL {
		req.status = ENOSYS
		req.serializeHeader(0)
	} else {
		ms.protocolServer.handleRequest(h, &req.request)
	}
	if req.suppressReply {
		if req.readResult != nil {
			req.readResult.Done()
		}
		completed = true
		return
	}
	if rr := req.readResult; rr != nil {
		if _, ok := rr.(*readResultData); !ok {
			ms.opts.Logger.Printf("a resumable server answers reads from memory only; opcode %v", operationName(op))
			rr.Done()
			req.readResult = nil
			req.outPayload = nil
			req.status = EIO
			req.serializeHeader(0)
		}
	}
	err := ms.writeChecked(&req.request)
	if err == nil {
		if op == _OP_DESTROY {
			ms.cancelAll()
			ms.terminal(nil)
		}
		completed = true
		return
	}
	outcome := replyFailure(op, err)
	if outcome == failUnclean && ms.abortedAfter(err) {
		outcome = failDisconnected
	}
	switch outcome {
	case failRetired:
		completed = true
		return
	case failDisconnected:
		ms.terminal(nil)
		ms.cancelAll()
		completed = true
		return
	}
	ms.opts.Logger.Printf("writer: write failed, err: %v. opcode: %v", err, operationName(op))
	ms.terminal(fmt.Errorf("%w: %v for %s", ErrUnclean, err, operationName(op)))
	completed = true
}

type replyOutcome int

const (
	failUnclean replyOutcome = iota
	failRetired
	failDisconnected
)

// replyFailure classifies a failed reply write. The kernel answers ENOENT to
// the reply of an INTERRUPT whose target it already completed, which is no
// fault; ENODEV means that the connection ended. Any other failure of any
// reply can leave a request unanswered.
func replyFailure(op uint32, err error) replyOutcome {
	switch {
	case op == _OP_INTERRUPT && errors.Is(err, syscall.ENOENT):
		return failRetired
	case errors.Is(err, syscall.ENODEV):
		return failDisconnected
	}
	return failUnclean
}

// writeChecked sends one complete reply frame with a single writev, retries
// an interrupted call, and requires that the kernel took every byte. It never
// splices and owns the read result: Done runs once, after the last attempt.
func (ms *Server) writeChecked(req *request) error {
	if req.readResult != nil {
		defer req.readResult.Done()
		req.outPayload, req.status = req.readResult.Bytes(req.outPayload)
		req.serializeHeader(len(req.outPayload))
	}
	iov := [][]byte{req.outHeaderBuf, req.outDataBuf, req.outPayload}
	total := len(req.outHeaderBuf) + len(req.outDataBuf) + len(req.outPayload)
	if declared := int(binary.LittleEndian.Uint32(req.outHeaderBuf[:4])); declared != total {
		return fmt.Errorf("reply header declares %d bytes and the frame has %d", declared, total)
	}
	for {
		n, err := ms.fuseFD.writevFD(iov)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if n != total {
			return fmt.Errorf("short reply write: %d of %d bytes", n, total)
		}
		return nil
	}
}

// refuseNotify refuses every notification. The kernel can block a notification
// write on a lock that a request holds while it waits for its reply, and a
// drain could not account for a retrieve; motte sends none.
func refuseNotify([][]byte) (int, syscall.Errno) { return 0, syscall.ENOSYS }

func (ms *Server) finish() error {
	rc := ms.resume
	ms.cancelAll()
	ms.retrieveMu.Lock()
	rtab := ms.retrieveTab
	ms.retrieveTab = make(map[uint64]*retrieveCacheRequest)
	ms.retrieveMu.Unlock()
	for _, reading := range rtab {
		reading.n = 0
		reading.st = ENODEV
		close(reading.ready)
	}
	rc.mu.Lock()
	for rc.inflight > 0 {
		rc.cond.Wait()
	}
	cause := rc.cause
	rc.mu.Unlock()
	ms.fuseFD.loops.Done()
	ms.fuseFD.close()
	ms.fileSystem.OnUnmount()
	return cause
}

// WaitParked returns once a Quiesce has stopped the reader, with requests that were read perhaps still running, or
// when ctx ends or the server ended.
func (ms *Server) WaitParked(ctx context.Context) error {
	rc := ms.resume
	stop := context.AfterFunc(ctx, func() {
		rc.mu.Lock()
		rc.cond.Broadcast()
		rc.mu.Unlock()
	})
	defer stop()
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for rc.state != rsParked && rc.state != rsQuiesced && rc.state != rsDead && ctx.Err() == nil {
		rc.cond.Wait()
	}
	switch {
	case rc.state == rsParked || rc.state == rsQuiesced:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	}
	return ErrDisconnected
}

// WaitingToQuiesce returns how many Quiesce calls wait for ServeFD to start.
func (ms *Server) WaitingToQuiesce() int {
	rc := ms.resume
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.quiesceWaiters
}

// Quiesce stops the reader, waits until every request that was read has been
// answered, and returns a new descriptor on the same open file; the server
// then no longer uses its own. It duplicates before it commits, so a failure
// leaves the server serving. Another holder of the connection must not read
// from it while the server runs. A handler that does not end keeps the drain
// waiting, so ctx should carry a deadline.
// When ctx ends first, even after the duplicate was made, the server keeps
// serving and Quiesce returns the context error. A server that ended or is
// unclean refuses with its cause. It does not call OnUnmount. A caller that
// holds other duplicates of an unclean connection must close all of them or
// abort the connection.
func (ms *Server) Quiesce(ctx context.Context) (int, error) {
	rc := ms.resume
	stop := context.AfterFunc(ctx, func() {
		rc.mu.Lock()
		rc.cond.Broadcast()
		rc.mu.Unlock()
	})
	defer stop()
	rc.mu.Lock()
	rc.quiesceWaiters++
	for rc.state == rsNew && ctx.Err() == nil {
		rc.cond.Wait()
	}
	rc.quiesceWaiters--
	if err := ctx.Err(); err != nil && rc.state == rsNew {
		rc.mu.Unlock()
		return -1, err
	}
	switch rc.state {
	case rsRunning:
	case rsDead:
		cause := rc.cause
		rc.mu.Unlock()
		if cause == nil {
			cause = ErrDisconnected
		}
		return -1, cause
	default:
		st := rc.state
		rc.mu.Unlock()
		return -1, fmt.Errorf("fuse: cannot quiesce a server in state %d", st)
	}
	unwatch, err := ms.watchDisconnect()
	if err != nil {
		rc.mu.Unlock()
		return -1, err
	}
	defer unwatch()
	rc.state = rsDraining
	rc.mu.Unlock()
	ms.fuseFD.file.SetReadDeadline(pastDeadline)

	rc.mu.Lock()
	rollback := func(err error) (int, error) {
		if rc.state == rsDraining || rc.state == rsParked {
			rc.state = rsRunning
			ms.fuseFD.file.SetReadDeadline(time.Time{})
			rc.cond.Broadcast()
		}
		rc.mu.Unlock()
		return -1, err
	}
	dead := func() (int, error) {
		cause := rc.cause
		rc.mu.Unlock()
		if cause == nil {
			cause = ErrDisconnected
		}
		return -1, cause
	}
	for rc.state == rsDraining && ctx.Err() == nil {
		rc.cond.Wait()
	}
	if rc.state == rsDead {
		return dead()
	}
	if ctx.Err() != nil {
		return rollback(ctx.Err())
	}
	for rc.inflight > 0 && rc.state == rsParked && ctx.Err() == nil {
		rc.cond.Wait()
	}
	if rc.state == rsDead {
		return dead()
	}
	if ctx.Err() != nil {
		return rollback(ctx.Err())
	}
	if ms.disconnected() {
		ms.cancelAll()
		ms.terminalLocked(nil)
		return dead()
	}
	var dup int
	var derr error
	if err := ms.fuseFD.withFD(func(fd int) { dup, derr = unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0) }); err != nil {
		return rollback(err)
	}
	if derr != nil {
		return rollback(derr)
	}
	if err := ctx.Err(); err != nil {
		unix.Close(dup)
		return rollback(err)
	}
	rc.state = rsQuiesced
	rc.cond.Broadcast()
	rc.mu.Unlock()
	unwatch()
	<-rc.done
	ms.fuseFD.close()
	return dup, nil
}
