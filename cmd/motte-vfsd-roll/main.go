// Command motte-vfsd-roll moves the nodes of one cluster to the release that the chart motte-vfsd has now, one node at a
// time, between the two colours of the plugin. It keeps no state, so a run that ended anywhere is continued by the next one.
// docs/design/csi-takeover.md, Two colours, says how. The standard library is its only dependency. Run it in a checkout of
// the release:
//
//	go run ./cmd/motte-vfsd-roll -namespace NAMESPACE -limit 2h
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	ns := flag.String("namespace", "", "namespace of the plugin")
	limit := flag.Duration("limit", 0, "time after which the run starts no new node")
	node := ""
	flag.Func("node", "move only this node, and fail when it cannot move now", func(name string) error {
		if name == "" {
			return errors.New("the name is empty, which would move every node")
		}
		node = name
		return nil
	})
	flag.Parse()
	if *ns == "" || *limit <= 0 || flag.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "usage: motte-vfsd-roll -namespace NAMESPACE -limit DURATION [-node NAME]")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	r := newRoller(kubectl, *ns, *limit, os.Stdout)
	r.node = node
	if err := r.run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// kubectlTimeout bounds one call. A status that takes longer is no answer.
const kubectlTimeout = 20 * time.Second

func kubectl(ctx context.Context, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, kubectlTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "kubectl", args...)
	cmd.WaitDelay = time.Second
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		return nil, fmt.Errorf("kubectl %s: %w: %s", args[0], err, strings.TrimSpace(stderr.String()))
	}
	return out, nil
}
