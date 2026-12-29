package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"syscall"
)

// podTokenClaims says what a service account token tells about the pod that it was made for.
type podTokenClaims struct {
	Pod, Node bool
	NodeName  string
}

// errPodToken carries no part of the token: an error of the decoder could quote it.
var errPodToken = errors.New("the pod token is not a JWT with a JSON payload")

var errPodTokenFile = errors.New("the pod token is not a regular file of at most 64 KiB")

const maxPodToken = 64 << 10

// podTokenFile reads the file with a bound and never waits for a writer, because the plugin calls it before it serves.
func podTokenFile(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, errPodTokenFile
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxPodToken+1))
	if err == nil && len(raw) > maxPodToken {
		err = errPodTokenFile
	}
	return raw, err
}

// readPodToken reads the claims of the token in the file and does not check its signature, because the plugin only
// presents the token.
func readPodToken(path string) (podTokenClaims, error) {
	raw, err := podTokenFile(path)
	if err != nil {
		return podTokenClaims{}, err
	}
	parts := strings.Split(strings.TrimSpace(string(raw)), ".")
	if len(parts) != 3 {
		return podTokenClaims{}, errPodToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return podTokenClaims{}, errPodToken
	}
	type object struct{ Name, UID string }
	var c struct {
		Kubernetes struct{ Pod, Node object } `json:"kubernetes.io"`
	}
	if json.Unmarshal(payload, &c) != nil {
		return podTokenClaims{}, errPodToken
	}
	whole := func(o object) bool { return o.Name != "" && o.UID != "" }
	return podTokenClaims{Pod: whole(c.Kubernetes.Pod), Node: whole(c.Kubernetes.Node), NodeName: c.Kubernetes.Node.Name}, nil
}

func logPodToken(l *slog.Logger, path, node string) {
	c, err := readPodToken(path)
	if err != nil {
		l.Warn("vfs.pod_token", "outcome", "error", "error", err.Error())
		return
	}
	l.Info("vfs.pod_token", "outcome", "read", "pod_claim", c.Pod, "node_claim", c.Node, "node_matches", c.Node && c.NodeName == node)
}
