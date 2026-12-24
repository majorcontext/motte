//go:build linux

package linux_test

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"

	"go.majorcontext.com/motte/volume"
)

const lostServer = "the FUSE server ended while its mount is in use"

// abortFUSE ends the connection of each FUSE mount of the rig, as a kernel or a server that fails does, and keeps the mounts.
func (r *csiRig) abortFUSE(t *testing.T, want int) {
	t.Helper()
	raw, err := os.ReadFile("/proc/" + r.ns + "/mountinfo")
	mustf(t, err, "read the mounts of the node")
	n := 0
	for _, l := range strings.Split(string(raw), "\n") {
		f := strings.Fields(l)
		if len(f) < 5 || !strings.HasPrefix(f[4], r.dir) || !strings.Contains(l, " - fuse.") {
			continue
		}
		_, minor, _ := strings.Cut(f[2], ":")
		mustf(t, os.WriteFile("/sys/fs/fuse/connections/"+minor+"/abort", []byte("1"), 0), "abort the connection of %s", f[4])
		n++
	}
	if n != want {
		t.Fatalf("the rig has %d FUSE mounts, want %d:\n%s", n, want, raw)
	}
}

// Nothing in the plugin calls a mount whose server ended, so without a watch the first sign is an ENOTCONN in a pod. The
// volumes of the second plugin come to it by a takeover and by a publish, and an unpublish and a takeover are no loss.
func TestACSIPluginLogsAFUSEServerThatEndsUnderAMountInUse(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
	r.nodeNamespace(t)
	commit := r.controlPlane(t)
	plane := r.attachPlane(t, commit)
	flags := []string{"-fuse-intree", "-takeover", "-attach-key-file", plane.keyFile}
	first := r.start(t, "the first plugin", bin, flags...)
	first.mustLog(t, answers)
	node := r.node(t)
	target := func(id string) string { return filepath.Join(r.dir, "pod", id) }
	mustf(t, os.MkdirAll(filepath.Join(r.dir, "pod"), 0o700), "pod dir")
	publish := func(d *daemon, ws, reps string) {
		pub := volume.Publication{Workspace: "w1", Epoch: 1, Repo: volRepo, Commit: commit, Runtime: "e2e"}
		_, err := node.NodePublishVolume(rpcCtx(t), &csi.NodePublishVolumeRequest{VolumeId: ws, TargetPath: target(ws), VolumeContext: podAttrs(pub.Attributes())})
		mustf(t, err, "publish %s\n%s", ws, d.dump())
		mustf(t, publishRepos(t, node, plane, reps, target(reps), podUID), "publish %s\n%s", reps, d.dump())
	}
	unpublish := func(d *daemon, ids ...string) {
		for _, id := range ids {
			_, err := node.NodeUnpublishVolume(rpcCtx(t), &csi.NodeUnpublishVolumeRequest{VolumeId: id, TargetPath: target(id)})
			mustf(t, err, "unpublish %s\n%s", id, d.dump())
		}
	}
	lost := func(ws, reps string) []string {
		line := `"level":"ERROR","msg":"` + lostServer + `","workspace_id":"w1",`
		return []string{line + `"repo":"` + volRepo + `","mount_id":"` + ws + `"`, line + `"mount_id":"` + reps + `"`}
	}
	mustLose := func(d *daemon, ws, reps string) {
		r.abortFUSE(t, 2)
		for _, line := range lost(ws, reps) {
			if _, ok := d.waitMatch(t, line, 30*time.Second); !ok {
				t.Fatalf("the plugin ended before it logged %s: %s", line, d.dump())
			}
		}
		unpublish(d, ws, reps)
	}
	publish(first, "w-moved", "r-moved")
	second := r.start(t, "the second plugin", bin, flags...)
	first.mustEnd(t)
	first.mustNotHaveLogged(t, lostServer)
	second.mustLog(t, answers)
	mustLose(second, "w-moved", "r-moved")
	publish(second, "w-new", "r-new")
	mustLose(second, "w-new", "r-new")
	publish(second, "w-quiet", "r-quiet")
	unpublish(second, "w-quiet", "r-quiet")
	mustf(t, second.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
	second.mustEnd(t)
	for _, line := range lost("w-quiet", "r-quiet") {
		second.mustNotHaveLogged(t, line)
	}
}
