//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	podUIDEnv    = "MOTTE_POD_UID"
	servedPrefix = "served-"
	// freeLooks is the number of looks in a row that must find the node free before a standby serves it. The plugin that
	// serves starts again sooner than that when it ends, and it is the one that the node should keep.
	freeLooks = 12
)

// checkEvery is the period of the looks of a standby. Only the build of the end-to-end tests changes it.
var checkEvery = 5 * time.Second

// pod is the pod of this process. A pod takes a node over only until it has served that node once: after that another
// plugin serves only because it took the node over from this pod or replaced it, and a second takeover would take the
// node back. The kubelet restarts the container of a pod that was taken over for as long as the pod exists.
type pod struct{ state, uid string }

func thisPod(state, uid string) (pod, error) {
	if uid == "" || strings.ContainsAny(uid, "/ ") {
		return pod{}, fmt.Errorf("-takeover needs the UID of the pod in the environment variable %s, got %q: a restart of the container of a pod that was taken over must not take the node back", podUIDEnv, uid)
	}
	return pod{state, uid}, nil
}

func (p pod) servedPath() string { return filepath.Join(p.state, servedPrefix+p.uid) }

func (p pod) hasServed() (bool, error) {
	_, err := os.Lstat(p.servedPath())
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// markServed records that this pod serves the node, on disk before it returns, so that a crash of the node cannot forget
// it. Nothing removes the file of a pod that served: no process can tell that the pod is gone, and a pod without its file
// takes the node back. The file is empty and the node has one for each pod that served it.
func (p pod) markServed() error {
	if served, _ := p.hasServed(); served {
		return nil
	}
	return p.confirmServed()
}

// confirmServed is markServed for a cold start, whose pod can have a file that an earlier start created and did not live
// to sync.
func (p pod) confirmServed() error {
	served, err := p.hasServed()
	if err == nil {
		err = syncedFile(p.state, p.servedPath())
		if err != nil && !served {
			if rerr := os.Remove(p.servedPath()); !errors.Is(rerr, fs.ErrNotExist) {
				err = errors.Join(err, rerr)
			}
		}
	}
	if err != nil {
		return fmt.Errorf("this plugin does not serve, because the record that its pod served the node could not be written at %s; a disk that is full or read only does this: %w", p.servedPath(), err)
	}
	return nil
}

func syncedFile(dir, path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close(), syncDir(dir))
}

// neverServed removes the record of a pod whose takeover did not take, so that its next start can ask again. A crash
// before it leaves the record, and the pod stands by until a person has looked at the cause and deletes it.
func (p pod) neverServed() error {
	if err := os.Remove(p.servedPath()); err != nil {
		return fmt.Errorf("the record of a takeover that did not take stays, so this pod will stand by: %w", err)
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// standBy waits beside the plugin that serves the node and holds nothing of the node. It returns when the node was free
// at the first look, or later at every look for a while. waiting runs once when the wait begins. The result reports
// whether ctx ended the wait.
func standBy(ctx context.Context, free func() error, every time.Duration, waiting func()) (ended bool) {
	if free() == nil {
		return false
	}
	logger.Info("another plugin serves this node, which the pod of this process served before, so this process stands by")
	waiting()
	tick := time.NewTicker(every)
	defer tick.Stop()
	for looks := 0; looks < freeLooks; {
		select {
		case <-ctx.Done():
			return true
		case <-tick.C:
		}
		if free() == nil {
			looks++
		} else {
			looks = 0
		}
	}
	logger.Warn("no plugin serves this node any more, so the pod that stood by serves it again, cold")
	return false
}
