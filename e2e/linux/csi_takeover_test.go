//go:build linux

package linux_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	dir, endpoint, state, key string
}

func newCSIRig(t *testing.T) *csiRig {
	t.Helper()
	if os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, requireEnv, "the test needs root: the plugin refuses to start without the mount namespace of its own")
	}
	if _, err := exec.LookPath("unshare"); err != nil {
		transporttest.SkipOrFail(t, requireEnv, "unshare is missing: "+err.Error())
	}
	dir, err := os.MkdirTemp("", "csitake")
	mustf(t, err, "state dir")
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	r := &csiRig{dir: dir, endpoint: filepath.Join(dir, "csi", "csi.sock"), state: filepath.Join(dir, "state"), key: filepath.Join(dir, "key.json")}
	for _, d := range []string{filepath.Dir(r.endpoint), r.state} {
		mustf(t, os.Mkdir(d, 0o700), "mkdir %s", d)
	}
	k, err := signing.Generate()
	mustf(t, err, "generate the grant key")
	pem, err := k.PEM()
	mustf(t, err, "encode the grant key")
	body, err := json.Marshal(map[string]string{"kid": "k1", "key": string(pem)})
	mustf(t, err, "encode the key file")
	mustf(t, os.WriteFile(r.key, body, 0o600), "write the key file")
	return r
}

func (r *csiRig) start(t *testing.T, name, bin string, extra ...string) *daemon {
	t.Helper()
	args := append([]string{"--mount", bin, "csi", "-endpoint", r.endpoint, "-state", r.state, "-api", "http://127.0.0.1:1", "-grant-key-file", r.key,
		"-allowed-namespaces", "ns", "-node-id", "n", "-uid", "0", "-gid", "0"}, extra...)
	cmd := testcount.Command(t, "unshare", args...)
	cmd.Dir = r.dir
	return spawn(t, name, cmd)
}

func (r *csiRig) info(t *testing.T) {
	t.Helper()
	conn, err := grpc.NewClient("unix:"+r.endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	mustf(t, err, "dial the plugin")
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) //lint:allow wallclock a plugin that does not answer has no event
	defer cancel()
	_, err = csi.NewIdentityClient(conn).GetPluginInfo(ctx, &csi.GetPluginInfoRequest{})
	mustf(t, err, "GetPluginInfo")
}

func (d *daemon) exitCode(t *testing.T) int {
	t.Helper()
	d.mustEnd(t)
	return d.cmd.ProcessState.ExitCode()
}

func (d *daemon) running() bool {
	select {
	case <-d.exited:
		return false
	default:
		return true
	}
}

func TestACSIPluginTakesOverTwiceAndEachNewProcessServesTheHandoffNameOnlyAfterTheOldOneExited(t *testing.T) {
	t.Parallel()
	r := newCSIRig(t)
	bin := newVFSD(t)
	old := r.start(t, "the first plugin", bin, "-fuse-intree", "-takeover")
	old.mustLog(t, answers)
	r.info(t)
	second := r.start(t, "the second plugin", bin, "-fuse-intree", "-takeover")
	if code := old.exitCode(t); code != 0 {
		t.Fatalf("the old plugin ended with %d after the takeover: %s", code, old.dump())
	}
	second.mustLog(t, answers)
	r.info(t)
	second.mustLog(t, "the node cache is promoted")
	if held, err := store.NodeCacheHeld(filepath.Join(r.state, "cache")); err != nil || !held {
		t.Fatalf("the node cache is held: %v, %v", held, err)
	}
	third := r.start(t, "the third plugin", bin, "-fuse-intree", "-takeover")
	if code := second.exitCode(t); code != 0 {
		t.Fatalf("the second plugin ended with %d after the takeover: %s", code, second.dump())
	}
	third.mustLog(t, answers)
	r.info(t)
}

func TestAPluginOfTheNewBuildBesideThePreviousReleaseExitsAndLeavesItServing(t *testing.T) {
	t.Parallel()
	r := newCSIRig(t)
	prev := binary(t, "MOTTE_TEST_VFSD", "")
	bin := newVFSD(t)
	old := r.start(t, "the previous release", prev)
	old.mustLog(t, "serving")
	r.info(t)
	fresh := r.start(t, "the new plugin", bin, "-fuse-intree", "-takeover")
	if code := fresh.exitCode(t); code == 0 {
		t.Fatalf("the new plugin ended with 0 beside a plugin without a takeover server: %s", fresh.dump())
	}
	if !strings.Contains(fresh.dump(), "no takeover server") {
		t.Fatalf("the new plugin did not say that the node has no takeover server: %s", fresh.dump())
	}
	if !old.running() {
		t.Fatalf("the previous release ended: %s", old.dump())
	}
	r.info(t)
}
