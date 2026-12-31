//go:build linux

package linux_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"

	"go.majorcontext.com/motte/volume"
)

const lostServer = "the FUSE server ended while its mount is in use"

// abortFUSE ends the connection of each FUSE mount of the rig, as a kernel or a server that fails does, and keeps the mounts.
func (r *csiRig) abortFUSE(t *testing.T, d *daemon, want int) {
	t.Helper()
	raw, err := os.ReadFile("/proc/" + strconv.Itoa(d.cmd.Process.Pid) + "/mountinfo")
	mustf(t, err, "read the mounts of the plugin")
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
// A volume whose server ended keeps the plugin from a takeover until it is unpublished.
func TestACSIPluginLogsAFUSEServerThatEndsUnderAMountInUse(t *testing.T) {
	t.Parallel()
	r, bin := newCSIRig(t), newVFSD(t)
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
	identity := r.identity(t)
	mustCount := func(d *daemon, served, lost string) {
		t.Helper()
		info, err := identity.GetPluginInfo(rpcCtx(t), &csi.GetPluginInfoRequest{})
		mustf(t, err, "the status of the plugin: %s", d.dump())
		if m := info.GetManifest(); m["served"] != served || m["lost"] != lost {
			t.Fatalf("the plugin counts %s volumes that it serves and %s lost ones, want %s and %s: %s", m["served"], m["lost"], served, lost, d.dump())
		}
	}
	mustLose := func(d *daemon, ws, reps string, broken func()) {
		mustCount(d, "2", "0")
		r.abortFUSE(t, d, 2)
		for _, line := range lost(ws, reps) {
			if _, ok := d.waitMatch(t, line, 30*time.Second); !ok {
				t.Fatalf("the plugin ended before it logged %s: %s", line, d.dump())
			}
		}
		mustCount(d, "0", "2")
		if broken != nil {
			broken()
		}
		unpublish(d, ws, reps)
		mustCount(d, "0", "0")
	}
	publish(first, "w-moved", "r-moved")
	second := r.start(t, "the second plugin", bin, flags...)
	first.mustEnd(t)
	first.mustNotHaveLogged(t, lostServer)
	second.mustLog(t, answers)
	node = r.node(t)
	mustLose(second, "w-moved", "r-moved", nil)
	publish(second, "w-new", "r-new")
	// A plugin that starts before the promotion refuses for another reason: the second one does not own the cache yet.
	second.mustLog(t, "the node cache is promoted")
	mustLose(second, "w-new", "r-new", func() {
		refused := r.start(t, "the refused plugin", bin, flags...)
		refused.mustEnd(t)
		const why = "no takeover until these volumes are unpublished, because their FUSE servers ended: r-new (workspace w1, mounted at "
		if _, ok := second.waitMatch(t, why+target("r-new"), 30*time.Second); !ok {
			t.Fatalf("the old plugin does not name the broken volume: %s", second.dump())
		}
		if refused.cmd.ProcessState.ExitCode() == 0 || !strings.Contains(refused.dump(), why) {
			t.Fatalf("the new plugin did not end with the reason of the old one: %s", refused.dump())
		}
		mustCount(second, "0", "2")
	})
	publish(second, "w-quiet", "r-quiet")
	third := r.start(t, "the third plugin", bin, flags...)
	second.mustEnd(t)
	third.mustLog(t, answers)
	node, identity = r.node(t), r.identity(t)
	mustCount(third, "2", "0")
	unpublish(third, "w-quiet", "r-quiet")
	mustf(t, third.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
	third.mustEnd(t)
	for _, line := range lost("w-quiet", "r-quiet") {
		second.mustNotHaveLogged(t, line)
		third.mustNotHaveLogged(t, line)
	}
}
