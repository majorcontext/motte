//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

type intreeOpts struct {
	mnt         string
	nodeLog     string
	handoffSock string
}

func intreeSupported() error { return nil }

var errNodeLogOnMount = errors.New("the node log lies on the mount or is a symbolic link")

func checkNodeLog(mnt, nodeLog string) error {
	abs := func(p string) (string, error) {
		a, err := filepath.Abs(p)
		if err != nil {
			return "", err
		}
		dir, err := filepath.EvalSymlinks(filepath.Dir(a))
		if err != nil {
			return "", err
		}
		return filepath.Join(dir, filepath.Base(a)), nil
	}
	m, err := abs(mnt)
	if err != nil {
		return err
	}
	l, err := abs(nodeLog)
	if err != nil {
		return err
	}
	if l == m || strings.HasPrefix(l, m+"/") {
		return fmt.Errorf("%w: %s", errNodeLogOnMount, nodeLog)
	}
	if fi, err := os.Lstat(l); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", errNodeLogOnMount, nodeLog)
	}
	return nil
}

func startIntree(ctx context.Context, v *lower.VFS, o intreeOpts, takeover bool, bindCtl func(replace bool) (func() error, error)) (func() error, func() error, error) {
	if err := checkNodeLog(o.mnt, o.nodeLog); err != nil {
		return nil, nil, err
	}
	var m *lower.Intree
	if takeover {
		pre, err := lower.PreReplayLog(o.nodeLog)
		if err != nil {
			logger.Info("no node log to replay before the takeover", "error", err.Error())
			pre = nil
		}
		var commit func() error
		taken, err := lower.RequestTakeover(ctx, o.handoffSock, lower.NewHello(), func(dev, log *os.File, state []byte) (lower.Adopted, error) {
			var aerr error
			if m, aerr = v.AdoptIntreeHeld(ctx, o.mnt, lower.MountOpts{DefaultPermission: true}, dev, log, state, pre); aerr != nil {
				return nil, aerr
			}
			if commit, aerr = bindCtl(true); aerr != nil {
				return nil, errors.Join(aerr, m.Abandon())
			}
			return m, nil
		})
		if err != nil {
			return nil, nil, err
		}
		if taken {
			logger.Info("took over the mount", "mnt", o.mnt)
			if err := commit(); err != nil {
				return nil, nil, errors.Join(err, m.Unmount())
			}
			if err := serveTakeovers(ctx, v, m, o); err != nil {
				return nil, nil, errors.Join(err, m.Unmount())
			}
			return m.Unmount, m.Wait, nil
		}
	}
	v.SetNodeLog(o.nodeLog)
	m, err := v.MountIntree(ctx, o.mnt, lower.MountOpts{DefaultPermission: true})
	if err != nil {
		return nil, nil, err
	}
	if _, err := bindCtl(false); err != nil {
		return nil, nil, errors.Join(err, m.Unmount())
	}
	if err := serveTakeovers(ctx, v, m, o); err != nil {
		_ = m.Unmount()
		return nil, nil, err
	}
	return m.Unmount, m.Wait, nil
}

func serveTakeovers(ctx context.Context, v *lower.VFS, m *lower.Intree, o intreeOpts) error {
	log := v.NodeLogFile()
	if log == nil {
		return errors.New("the mount has no node log to hand over")
	}
	ln, err := lower.ListenTakeover(o.handoffSock)
	if err != nil {
		return err
	}
	ln.SetUnlinkOnClose(false)
	srv := &lower.TakeoverServer{Hello: lower.NewHello(), Log: log, Export: func(ctx context.Context) (lower.Handoff, error) {
		e, err := m.Export(ctx)
		if err != nil {
			return nil, err
		}
		return e, nil
	}, Logf: func(format string, args ...any) { logger.Warn(fmt.Sprintf(format, args...)) }}
	go func() {
		go func() { <-ctx.Done(); _ = ln.Close() }()
		if err := srv.Serve(ctx, ln); err == nil {
			logger.Info("the mount was taken over by another process")
		}
	}()
	return nil
}
