//go:build linux && (amd64 || arm64)

package fuseoverlay

import (
	"context"
	"os"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

func (l *fuseLower) canExport() error {
	if _, ok := l.srv.(intreeMount); !ok || l.v.NodeLogFile() == nil {
		return refuse("the lower is not served by the in-tree server with a node log")
	}
	return nil
}

func (l *fuseLower) export(ctx context.Context) (lowerExport, error) {
	in, ok := l.srv.(intreeMount)
	if !ok {
		return nil, refuse("the lower is not served by the in-tree server")
	}
	e, err := in.Export(ctx)
	if err != nil {
		return nil, err
	}
	return intreeExport{l, e}, nil
}

type intreeExport struct {
	l *fuseLower
	e *lower.Exported
}

func dup(fd uintptr, name string) (*os.File, error) {
	n, err := unix.FcntlInt(fd, unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(n), name), nil
}

func (x intreeExport) files() (dev, log *os.File, err error) {
	log = x.l.v.NodeLogFile()
	if dev, err = dup(uintptr(x.e.FD()), "/dev/fuse"); err != nil {
		return nil, nil, err
	}
	if log, err = dup(log.Fd(), log.Name()); err != nil {
		_ = dev.Close()
		return nil, nil, err
	}
	return dev, log, nil
}

func (x intreeExport) state() []byte { return x.e.State() }

func (x intreeExport) rollback() error { return x.e.Rollback() }

func (x intreeExport) done() error {
	err := x.e.Done()
	x.l.srv, x.l.log = nil, ""
	x.l.close()
	return err
}

func (l *fuseLower) adopt(ctx context.Context, in Lower) (heldLower, error) {
	log := in.Dir + ".nodes"
	l.v.SetNodeLog(log)
	m, err := l.v.AdoptIntreeHeld(ctx, in.Dir, lower.MountOpts{DefaultPermission: true}, in.Dev, in.Log, in.State, nil)
	if err != nil {
		return nil, err
	}
	l.srv, l.log = m, log
	return heldIntree{l, m}, nil
}

type heldIntree struct {
	l *fuseLower
	m *lower.Intree
}

func (h heldIntree) start() {
	h.m.Start()
	h.m.Watch(h.l.tel, &h.l.dead)
}

func (h heldIntree) abandon() error {
	h.l.log = ""
	return h.m.Abandon()
}
