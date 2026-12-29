//go:build linux

package linux_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/signing"
)

const answers = "the takeover server answers at the handoff socket"

type csiRig struct {
	dir, sock, state, key string
	api, ns               string
	store                 *store.HTTPStore
	layers                [layerTrees]string
	containerN            atomic.Int32
}

// layerTrees is the number of trees in the commit of the control plane that a volume can have as a layer.
const layerTrees = 30

func layerFile(i int) string { return fmt.Sprintf("only-in-layer%02d", i) }

func newCSIRig(t *testing.T) *csiRig {
	t.Helper()
	if _, err := exec.LookPath("unshare"); err != nil || os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, requireEnv, "the test needs root and unshare, because the plugin runs in a mount namespace of its own")
	}
	dir, err := os.MkdirTemp("", "csitake")
	mustf(t, err, "state dir")
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	r := &csiRig{dir: dir, sock: filepath.Join(dir, "c", "csi.sock"), state: filepath.Join(dir, "state"), key: filepath.Join(dir, "key.json"), api: "http://127.0.0.1:1"}
	k, err := signing.Generate()
	mustf(t, err, "key")
	pem, _ := k.PEM()
	body, _ := json.Marshal(map[string]string{"kid": "k1", "key": string(pem)})
	mustf(t, errors.Join(os.MkdirAll(filepath.Dir(r.sock), 0o700), os.Mkdir(r.state, 0o700), os.WriteFile(r.key, body, 0o600)), "set up")
	r.nodeNamespace(t)
	return r
}

func (r *csiRig) start(t *testing.T, name, bin string, extra ...string) *daemon {
	t.Helper()
	return r.startEnv(t, name, bin, nil, extra...)
}

// container enters a new container of the node: a mount namespace that is a copy of the one of the node, a /run of its
// own, and a cgroup with a path of the shape that the kubelet and the runtime make. The pid stays. $1 is the cgroup.
const container = `mount --make-private /run; mount -t tmpfs tmpfs /run; echo $$ > "$1/cgroup.procs"; shift; exec "$@"`

func (r *csiRig) startEnv(t *testing.T, name, bin string, env []string, extra ...string) *daemon {
	t.Helper()
	uid := strings.ReplaceAll(name, " ", "-")
	root := filepath.Join("/sys/fs/cgroup", filepath.Base(r.dir)+".slice")
	pod := filepath.Join(root, "kubepods-pod"+uid+".slice")
	cg := filepath.Join(pod, fmt.Sprintf("cri-containerd-%d.scope", r.containerN.Add(1)))
	mustf(t, os.MkdirAll(cg, 0o755), "the cgroup of the container")
	t.Cleanup(func() {
		for _, dir := range []string{cg, pod, root} {
			_ = os.Remove(dir)
		}
	})
	cmd := testcount.Command(t, "nsenter", append([]string{"--mount=/proc/" + r.ns + "/ns/mnt", "unshare", "--mount", "--propagation", "unchanged",
		"sh", "-ec", container, "container", cg, bin, "csi", "-endpoint", r.sock, "-state", r.state, "-api", r.api,
		"-grant-key-file", r.key, "-allowed-namespaces", "ns", "-uid", "0", "-gid", "0"}, extra...)...)
	cmd.Dir = r.dir
	cmd.Env = append(append(os.Environ(), "MOTTE_POD_UID="+uid), env...)
	d := spawn(t, name, cmd)
	d.cgroup = cg
	return d
}

func (r *csiRig) answers(t *testing.T) {
	t.Helper()
	conn, err := grpc.NewClient("unix:"+r.sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	mustf(t, err, "dial the plugin")
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) //lint:allow wallclock a plugin that does not answer has no event
	defer cancel()
	_, err = csi.NewIdentityClient(conn).GetPluginInfo(ctx, &csi.GetPluginInfoRequest{}, grpc.WaitForReady(true))
	mustf(t, err, "GetPluginInfo")
}

func TestACSIPluginTakesOverTwiceAndEachNewProcessServesTheHandoffNameOnlyAfterTheOldOneExited(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	prev := r.start(t, "the first plugin", bin, "-fuse-intree", "-takeover")
	for _, name := range []string{"second", "third"} {
		prev.mustLog(t, answers)
		r.answers(t)
		next := r.start(t, name, bin, "-fuse-intree", "-takeover")
		prev.mustEnd(t)
		if prev.cmd.ProcessState.ExitCode() != 0 {
			t.Fatalf("the plugin before the %s ended with %v", name, prev.cmd.ProcessState)
		}
		next.mustLog(t, "the node cache is promoted")
		if held, err := store.NodeCacheHeld(filepath.Join(r.state, "cache")); err != nil || !held {
			t.Fatalf("the node cache is held: %v, %v", held, err)
		}
		prev = next
	}
	prev.mustLog(t, answers)
	r.answers(t)
}

func TestAPluginOfTheNewBuildBesideThePreviousReleaseExitsAndLeavesItServing(t *testing.T) {
	t.Parallel()
	r := newCSIRig(t)
	old := r.start(t, "the previous release", binary(t, "MOTTE_TEST_VFSD", ""))
	old.mustLog(t, "serving")
	r.answers(t)
	fresh := r.start(t, "the new plugin", newVFSD(t), "-fuse-intree", "-takeover")
	fresh.mustEnd(t)
	if fresh.cmd.ProcessState.ExitCode() == 0 || !strings.Contains(fresh.dump(), "no takeover server") {
		t.Fatalf("the new plugin beside a plugin without a takeover server: %s", fresh.dump())
	}
	select {
	case <-old.exited:
		t.Fatalf("the previous release ended: %s", old.dump())
	default:
	}
	r.answers(t)
}
