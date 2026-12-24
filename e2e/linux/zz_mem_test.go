//go:build linux

package linux_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/volume"
)

func rss(d *daemon) string {
	raw, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", d.cmd.Process.Pid))
	var out []string
	for _, l := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(l, "Name") || strings.HasPrefix(l, "VmRSS") || strings.HasPrefix(l, "RssAnon") || strings.HasPrefix(l, "Threads") {
			out = append(out, strings.Join(strings.Fields(l), " "))
		}
	}
	return strings.Join(out, ", ")
}

func TestACSIPluginZZMemory(t *testing.T) {
	r, bin := newCSIRig(t), newVFSD(t)
	r.nodeNamespace(t)
	commit := r.controlPlane(t)
	plane := r.attachPlane(t, commit)
	for _, kind := range []string{"repos", "workspace"} {
		r.state = filepath.Join(r.dir, "state-"+kind)
		r.sock = filepath.Join(r.dir, "c", kind+".sock")
		if err := os.Mkdir(r.state, 0o700); err != nil {
			t.Fatal(err)
		}
		d := r.start(t, "mem "+kind, bin, "-fuse-intree", "-takeover", "-attach-key-file", plane.keyFile)
		d.mustLog(t, answers)
		time.Sleep(time.Second) //lint:allow wallclock temporary
		memLog(t, "MEM %s 0 lowers: %s", kind, rss(d))
		node := r.node(t)
		for i := 1; i <= 20; i++ {
			target := filepath.Join(r.dir, "mem", kind, fmt.Sprint(i))
			_ = os.MkdirAll(filepath.Dir(target), 0o700)
			probe := target + "/hello.txt"
			if kind == "repos" {
				probe = target + "/acme/x/hello.txt"
				mustf(t, publishRepos(t, node, plane, fmt.Sprintf("m%d", i), target, fmt.Sprintf("0a1b2c3d-0000-4000-8000-0000000001%02d", i)), "publish")
			} else {
				ws := "w1"
				if i > 1 {
					ws = fmt.Sprintf("mw%d", i)
				}
				pub := volume.Publication{Workspace: ws, Epoch: 1, Repo: volRepo, Commit: commit, Runtime: "e2e"}
				_, err := node.NodePublishVolume(rpcCtx(t), &csi.NodePublishVolumeRequest{VolumeId: fmt.Sprintf("w%d", i), TargetPath: target, VolumeContext: podAttrs(pub.Attributes())})
				mustf(t, err, "publish")
			}
			out, err := testcount.Command(t, "nsenter", "--mount=/proc/"+r.ns+"/ns/mnt", "sh", "-c", "for j in $(seq 100 163); do cat "+filepath.Dir(probe)+"/r$j >/dev/null & done; wait; cat "+probe).CombinedOutput()
			if string(out) != "base\n" {
				t.Fatalf("%q %v", out, err)
			}
			if i == 1 || i == 20 {
				time.Sleep(3 * time.Second) //lint:allow wallclock temporary
				memLog(t, "MEM %s %d lowers: %s", kind, i, rss(d))
			}
		}
	}
}

func memLog(t *testing.T, format string, a ...any) {
	f, err := os.OpenFile(os.Getenv(promotionLogEnv), os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o644)
	mustf(t, err, "open the log")
	defer f.Close()
	fmt.Fprintf(f, format+"\n", a...)
}
