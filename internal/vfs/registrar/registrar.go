//go:build linux

// Package registrar registers the CSI driver of a node with the kubelet, and can stand beside another registrar.
package registrar

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"

	"go.majorcontext.com/motte/internal/vfs/csi"
)

const (
	lookEvery = time.Second
	// settle is the number of looks in a row that must find no live registrar. The node-driver-registrar unlinks the name
	// and binds it again at its start; a socket that appears between the two ends that registrar.
	settle = 3
	// retryAfter is the number of looks before a registration that the kubelet refused is offered again. The kubelet
	// does not retry one that failed after it called the plugin.
	retryAfter = 5
	// answerWithin is the number of looks after GetInfo in which the kubelet must confirm or refuse. It tries a socket
	// once, so when its answer is lost nothing else follows for that socket. A new socket can unregister a driver whose
	// confirmation was lost for a moment, so the number doubles with each one, up to answerAtMost, until a confirmation.
	answerWithin = 30
	answerAtMost = 600
)

// Registrar offers the driver in Dir under the name that the node-driver-registrar uses, <Driver>-reg.sock, because the
// kubelet refuses a second socket for a driver that is registered. It keeps these rules, so that it can wait beside the
// registrar container of a plugin pod, which replaces the name at its start and removes it at its SIGTERM, whoever
// owns it:
//   - it takes the name only when no process answers there, and no step of it replaces or removes a live socket of
//     another process;
//   - it never removes its own socket, also not at its end, so its end does not unregister the driver;
//   - it looks again every second, so it takes over when the other registrar ends, and restores a name that the end of
//     the other registrar removed.
type Registrar struct {
	Driver string
	// Endpoint is the path of csi.sock on the host, for the kubelet. Plugin is the path of the same socket here.
	Endpoint, Plugin string
	Dir              string
	// ReadyFile exists while the node has a working registrar: this one, once the kubelet confirmed the registration, or
	// another one that answers at the name.
	ReadyFile string
	Log       *slog.Logger

	own *offer
	// dead is the socket that refused a connect in the last look. The open descriptor keeps its inode, so no socket that
	// is bound later has the same number.
	dead   *os.File
	misses int
	// unanswered is the number of sockets in a row that the kubelet asked and gave no answer.
	unanswered int
	last       string
	up         bool
	// judged is a test hook between the judgement of the name and the first rename.
	judged func()
}

type offer struct {
	fi         os.FileInfo
	ln         net.Listener
	srv        *grpc.Server
	asked      atomic.Bool
	registered atomic.Bool
	refused    atomic.Bool
	looks      int
}

func (r *Registrar) Run(ctx context.Context) error {
	if err := remove(r.ReadyFile); err != nil {
		return err
	}
	defer r.drop()
	defer r.unpin()
	tick := time.NewTicker(lookEvery)
	defer tick.Stop()
	for {
		if err := r.look(); err != nil {
			r.say(slog.LevelError, "the look at the registration failed: "+err.Error())
			if err := r.ready(false); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

func (r *Registrar) name() string { return filepath.Join(r.Dir, r.Driver+"-reg.sock") }

func (r *Registrar) aside() string { return filepath.Join(r.Dir, "."+r.Driver+"-reg.old") }

func (r *Registrar) look() error {
	if err := r.giveBack(); err != nil {
		return err
	}
	cur, err := os.Lstat(r.name())
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if o := r.own; o != nil && cur != nil && os.SameFile(cur, o.fi) {
		if o.registered.Load() {
			r.unanswered, o.looks = 0, 0
			r.say(slog.LevelInfo, "the kubelet registered the driver through this registrar")
			return r.ready(true)
		}
		refused, limit := o.refused.Load(), retryAfter
		if !refused {
			limit = min(answerWithin<<min(r.unanswered, 10), answerAtMost)
		}
		if !refused && !o.asked.Load() {
			return r.ready(false)
		}
		if o.looks++; o.looks < limit {
			return r.ready(false)
		}
		if !refused {
			r.unanswered++
			r.Log.Warn("the kubelet asked for the driver and gave no result; offering a new socket", "count", r.unanswered, "after_looks", limit)
		}
		return errors.Join(r.ready(false), r.offer(cur))
	}
	if r.own != nil {
		r.say(slog.LevelInfo, "another process took or removed the registration socket")
		r.drop()
	}
	live, err := csi.EndpointLive(r.name())
	if err != nil {
		return err
	}
	if live {
		r.unpin()
		r.misses = 0
		r.say(slog.LevelInfo, "another registrar serves this node; waiting")
		return r.ready(true)
	}
	if err := r.ready(false); err != nil {
		return err
	}
	if err := r.pin(cur); err != nil {
		return err
	}
	if r.misses++; r.misses < settle {
		return nil
	}
	if live, err := csi.EndpointLive(r.Plugin); err != nil || !live {
		r.say(slog.LevelInfo, "no registrar serves this node; waiting for the plugin")
		return err
	}
	return r.offer(cur)
}

// giveBack ends the move of a socket that a process left between the rename in setAside and its proof. The socket gets its
// name back unjudged, and the looks that follow judge it. Only a live one replaces another socket, one that is ours or dead.
func (r *Registrar) giveBack() error {
	if _, err := os.Lstat(r.aside()); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	err := unix.Renameat2(unix.AT_FDCWD, r.aside(), unix.AT_FDCWD, r.name(), unix.RENAME_NOREPLACE)
	if !errors.Is(err, unix.EEXIST) {
		return err
	}
	hidden, err := csi.EndpointLive(r.aside())
	if err != nil {
		return err
	}
	if !hidden {
		return remove(r.aside())
	}
	if cur, err := os.Lstat(r.name()); err == nil && (r.own == nil || !os.SameFile(cur, r.own.fi)) {
		if live, err := csi.EndpointLive(r.name()); err != nil || live {
			return err
		}
	}
	return os.Rename(r.aside(), r.name())
}

// pin keeps the socket that this look judged, and starts the count again when it is not the one of the last look: a
// registrar that starts binds its socket before it listens, and that socket refuses a connect too.
func (r *Registrar) pin(cur os.FileInfo) error {
	if cur == nil && r.dead == nil {
		return nil
	}
	if cur != nil && r.dead != nil {
		if fi, err := r.dead.Stat(); err != nil || os.SameFile(fi, cur) {
			return err
		}
	}
	r.unpin()
	r.misses = 0
	if cur == nil {
		return nil
	}
	f, err := os.OpenFile(r.name(), unix.O_PATH|unix.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	r.dead = f
	return nil
}

func (r *Registrar) unpin() {
	if r.dead != nil {
		_ = r.dead.Close()
	}
	r.dead = nil
}

// offer publishes a new socket in place of prev, which is nil, a socket that refused a connect, or our own. The kubelet
// ignores names with a leading dot and the loss of a name to a rename, and registers again when a socket appears.
func (r *Registrar) offer(prev os.FileInfo) error {
	next := filepath.Join(r.Dir, "."+r.Driver+"-reg.new")
	if err := remove(next); err != nil {
		return err
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: next, Net: "unix"})
	if err != nil {
		return err
	}
	ln.SetUnlinkOnClose(false)
	o := &offer{ln: ln}
	if err = os.Chmod(next, 0o600); err == nil {
		o.fi, err = os.Lstat(next)
	}
	if r.judged != nil {
		r.judged()
	}
	if err == nil && prev != nil {
		err = r.setAside(prev)
	}
	if err == nil {
		err = unix.Renameat2(unix.AT_FDCWD, next, unix.AT_FDCWD, r.name(), unix.RENAME_NOREPLACE)
	}
	if err != nil {
		return errors.Join(ln.Close(), remove(next), ignoreExist(err))
	}
	r.drop()
	r.unpin()
	// A kubelet that restarted asks the same socket again, and that result can be lost too.
	asked := func() {
		o.registered.Store(false)
		o.refused.Store(false)
		o.asked.Store(true)
	}
	o.srv = newServer(r.Driver, r.Endpoint, asked, func(ok bool, reason string) {
		o.registered.Store(ok)
		o.refused.Store(!ok)
		if !ok {
			r.Log.Error("the kubelet refused the registration", "reason", reason)
		}
	})
	r.own, r.misses = o, 0
	r.say(slog.LevelInfo, "this registrar offers the driver to the kubelet")
	go func() { _ = o.srv.Serve(ln) }()
	return nil
}

// setAside moves the socket at the name away and proves afterwards that it is the one that the caller judged: another
// registrar can bind the name between the judgement and the rename. A live socket of another process goes back.
func (r *Registrar) setAside(prev os.FileInfo) error {
	aside := r.aside()
	if err := os.Rename(r.name(), aside); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	got, err := os.Lstat(aside)
	if err != nil {
		return err
	}
	if r.own == nil || !os.SameFile(got, r.own.fi) {
		if live, err := csi.EndpointLive(aside); err != nil || live || !os.SameFile(got, prev) {
			return errors.Join(unix.EEXIST, err, ignoreExist(unix.Renameat2(unix.AT_FDCWD, aside, unix.AT_FDCWD, r.name(), unix.RENAME_NOREPLACE)))
		}
	}
	return remove(aside)
}

func (r *Registrar) drop() {
	if r.own != nil {
		r.own.srv.Stop()
		// Stop closes no listener that Serve has not reached yet.
		_ = r.own.ln.Close()
	}
	r.own = nil
}

func (r *Registrar) ready(yes bool) error {
	if yes == r.up {
		return nil
	}
	err := remove(r.ReadyFile)
	if yes {
		err = os.WriteFile(r.ReadyFile, nil, 0o600)
	}
	if err == nil {
		r.up = yes
	}
	return err
}

func (r *Registrar) say(level slog.Level, msg string) {
	if msg != r.last {
		r.last = msg
		r.Log.Log(context.Background(), level, msg, "socket", r.name())
	}
}

func remove(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func ignoreExist(err error) error {
	if errors.Is(err, unix.EEXIST) {
		return nil
	}
	return err
}
