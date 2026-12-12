//go:build linux

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

const supersededName = "superseded-pod"

// markSuperseded records that the plugin of the pod was taken over. The kubelet restarts the container of the pod after
// it exits while the pod still exists, and the restarted process would follow the plugin that took over and take the
// node back. The name of a pod is new for each pod, so a mark never blocks another pod.
func markSuperseded(state, pod string) error {
	tmp, err := os.CreateTemp(state, ".superseded-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.WriteString(pod); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(state, supersededName))
}

func isSuperseded(state, pod string) bool {
	b, err := os.ReadFile(filepath.Join(state, supersededName))
	return pod != "" && err == nil && strings.TrimSpace(string(b)) == pod
}

// idleWhileSuperseded holds a restarted process of a superseded pod until ctx ends, so the process holds no node resource
// and does not follow the plugin that took over.
func idleWhileSuperseded(ctx context.Context, state, pod string) bool {
	if !isSuperseded(state, pod) {
		return false
	}
	logger.Info("the plugin of this pod was taken over, so this restart holds nothing and waits for SIGTERM", "marker", filepath.Join(state, supersededName), "pod", pod)
	<-ctx.Done()
	return true
}

// checkPodName refuses -takeover without POD_NAME: the mark of a takeover names the pod, so without the name a restarted
// container would take the node back and nothing would say so.
func checkPodName(takeover bool, pod string) error {
	if takeover && pod == "" {
		return errors.New("-takeover needs the environment variable POD_NAME, the name of the pod: a restart of the container of a pod that was taken over must not take the node back")
	}
	return nil
}
