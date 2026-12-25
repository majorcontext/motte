//go:build linux

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"strconv"
	"time"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go.majorcontext.com/motte/internal/vfs/csi"
)

func init() { probeCommands["csi-status"] = runCSIStatus }

// The status is a contract with the program that moves the nodes to a new plugin (docs/design/csi-takeover.md). A plugin
// that serves gives it as the manifest of GetPluginInfo, so it holds nothing about a pod or a volume but a number.
const (
	defaultEndpoint  = "/csi/csi.sock"
	defaultReadyFile = "/run/motte-vfsd.ready"

	statusVersion  = "v1"
	statusPID      = "pid"
	statusTakeover = "takeover"
	statusServed   = "served"
	statusLost     = "lost"

	// roleStarting is a plugin that is not ready.
	roleStarting = "starting"

	// takeoverNone is a plugin that does not serve.
	takeoverNone = "none"
	// takeoverOff is a plugin without -takeover.
	takeoverOff = "off"
	// takeoverWaiting is a plugin that has not published its socket yet, because the old process has not ended.
	takeoverWaiting = "waiting"
	takeoverReady   = "ready"
	// takeoverSilent is a plugin whose takeover server gives no answer: it is stuck, or a takeover runs.
	takeoverSilent = "silent"
	// takeoverEnded is a plugin that serves its volumes and that no other plugin can take over.
	takeoverEnded = "ended"

	countUnknown = "unknown"
)

// statusBound is the time for an answer of the plugin, and selfBound that for the plugin to ask its own takeover server
// meanwhile.
const (
	statusBound = 2 * time.Second
	selfBound   = time.Second
)

var errUnsettled = errors.New("a volume is being published over a mount, which can be a new one or a lost one")

// countVolumes counts the volumes that pods have mounted, by whether this process serves them. A volume that nobody
// serves is lost: the plugin or the FUSE server that did ended. The targets are read before and after the mounts, so a
// volume that changes meanwhile is not lost. A teardown that is not finished counts as lost too: a takeover would leave
// it to nobody.
func countVolumes(targets func() map[string]csi.Service, unfinished func() []string, mounts func() ([][]string, error)) (served, lost int, err error) {
	mine := targets()
	vols, err := mounts()
	if err != nil {
		return 0, 0, err
	}
	maps.Copy(mine, targets())
	for _, at := range vols {
		s := csi.Unserved
		for _, m := range at {
			s = max(s, mine[m])
		}
		switch s {
		case csi.Unsettled:
			return 0, 0, errUnsettled
		case csi.Served:
			served++
		default:
			lost++
		}
	}
	return served, lost + len(unfinished()), nil
}

// lostVolumes is the count for the telemetry. Before this plugin is the owner of the node, the volumes that it does not
// serve are those of the old plugin, and not lost.
func lostVolumes(owner func() bool, volumes func() (served, lost int, err error)) func() (int, error) {
	return func() (int, error) {
		if !owner() {
			return 0, errUnsettled
		}
		_, lost, err := volumes()
		return lost, err
	}
}

func pluginStatus(takeover string, volumes func() (served, lost int, err error)) map[string]string {
	served, lost := countUnknown, countUnknown
	if s, l, err := volumes(); err == nil {
		served, lost = strconv.Itoa(s), strconv.Itoa(l)
	}
	return map[string]string{statusPID: strconv.Itoa(os.Getpid()), statusTakeover: takeover, statusServed: served, statusLost: lost}
}

func statusLine(role string, m map[string]string) string {
	return fmt.Sprintf("%s role=%s takeover=%s served=%s lost=%s", statusVersion, role, m[statusTakeover], m[statusServed], m[statusLost])
}

// csiStatus gives the line for the plugin of this container. Another plugin can answer at the endpoint, which every
// plugin of the node shares, and its answer would pass for that of this one.
func csiStatus(ctx context.Context, readyFile, endpoint, proc string) (string, error) {
	idle := map[string]string{statusTakeover: takeoverNone, statusServed: "0", statusLost: countUnknown}
	pid, pidfd, role, err := ownPlugin(readyFile, proc)
	if errors.Is(err, fs.ErrNotExist) {
		return statusLine(roleStarting, idle), nil
	}
	if err != nil {
		return "", err
	}
	defer unix.Close(pidfd)
	if role == roleStandby {
		return statusLine(role, idle), nil
	}
	ctx, cancel := context.WithTimeout(ctx, statusBound)
	defer cancel()
	conn, err := grpc.NewClient("unix:"+endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	info, err := spec.NewIdentityClient(conn).GetPluginInfo(ctx, &spec.GetPluginInfoRequest{})
	if err != nil {
		return "", fmt.Errorf("the plugin does not answer at its endpoint: %w", err)
	}
	m := info.GetManifest()
	if m[statusPID] != strconv.Itoa(pid) {
		return "", fmt.Errorf("the process %q answers at the endpoint, not the plugin %d of this container", m[statusPID], pid)
	}
	return statusLine(role, m), nil
}

// runCSIStatus prints one line about the plugin of this container. It changes nothing.
func runCSIStatus(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("csi-status", flag.ExitOnError)
	endpoint := fl.String("endpoint", defaultEndpoint, "unix socket of the plugin")
	ready := fl.String("ready-file", defaultReadyFile, "file that the plugin writes at its ready point")
	_ = fl.Parse(args)
	line, err := csiStatus(ctx, *ready, *endpoint, "/proc")
	if err != nil {
		return err
	}
	_, err = fmt.Println(line)
	return err
}
