//go:build linux && (amd64 || arm64)

package main

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"

	"go.majorcontext.com/motte/internal/vfs/csi"
)

// Catches a change of the words that the program outside reads, and an answer of another plugin of the node, or of none,
// that passes for one of this container.
func TestTheStatusIsOneLineAboutThePluginOfThisContainer(t *testing.T) {
	t.Parallel()
	dir, pid := shortDir(t), strconv.Itoa(os.Getpid())
	targets := func() map[string]csi.Service {
		return map[string]csi.Service{"/served": csi.Served, "/ctl": csi.Served, "/broken": csi.Broken, "/new": csi.Unsettled}
	}
	at := func(vols ...[]string) func() ([][]string, error) {
		return func() ([][]string, error) { return vols, nil }
	}
	left := func() []string { return []string{"/vol/left"} }
	noTable := func() ([][]string, error) { return nil, errors.New("no mountinfo") }
	ask := func(name, file string, status func() map[string]string) (string, error) {
		sock := filepath.Join(dir, name+".sock")
		if status != nil {
			ln, err := net.Listen("unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			s := grpc.NewServer()
			spec.RegisterIdentityServer(s, &csi.NodePlugin{DriverName: "d", Status: status})
			go func() { _ = s.Serve(ln) }()
			t.Cleanup(s.Stop)
		}
		return csiStatus(t.Context(), file, sock, "/proc")
	}
	plugin := func(mounts func() ([][]string, error)) func() map[string]string {
		return func() map[string]string {
			return pluginStatus(takeoverReady, func() (int, int, error) { return countVolumes(targets, left, mounts) })
		}
	}
	other := func() map[string]string { return map[string]string{statusPID: "1", statusTakeover: takeoverReady} }
	for name, c := range map[string]struct {
		file   string
		status func() map[string]string
		want   string
	}{
		"starting": {filepath.Join(dir, "absent"), other, "v1 role=starting takeover=none served=0 lost=unknown"},
		"standby":  {readyFile(t, pid+" standby"), other, "v1 role=standby takeover=none served=0 lost=unknown"},
		"serving":  {readyFile(t, pid+" serving"), plugin(at([]string{"/a"}, []string{"/bind", "/served"}, []string{"/broken"})), "v1 role=serving takeover=ready served=1 lost=3"},
		"publish":  {readyFile(t, pid+" serving"), plugin(at([]string{"/served"}, []string{"/new"})), "v1 role=serving takeover=ready served=unknown lost=unknown"},
		"unknown":  {readyFile(t, pid+" serving"), plugin(noTable), "v1 role=serving takeover=ready served=unknown lost=unknown"},
		"other":    {readyFile(t, pid+" serving"), other, ""},
		"silent":   {readyFile(t, pid+" serving"), nil, ""},
	} {
		if got, err := ask(name, c.file, c.status); got != c.want || (err != nil) != (c.want == "") {
			t.Errorf("%s: %q, %v, want %q", name, got, err, c.want)
		}
	}
}

// Catches a new plugin that reports the volumes of the old one as lost while the takeover still runs.
func TestAPluginThatDoesNotOwnTheNodeKnowsNoLostVolume(t *testing.T) {
	t.Parallel()
	for _, owner := range []bool{false, true} {
		n, err := lostVolumes(func() bool { return owner }, func() (int, int, error) { return 0, 3, nil })()
		if owner && (n != 3 || err != nil) || !owner && err == nil {
			t.Errorf("owner %v: %d lost volumes, %v", owner, n, err)
		}
	}
}

// Catches a socket that only listens and passes for a takeover server: the kernel completes the connect.
func TestATakeoverServerThatIsStuckIsNotReady(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	stuck, works := filepath.Join(dir, "stuck.sock"), filepath.Join(dir, "h.sock")
	ln, err := net.Listen("unixpacket", stuck)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	idleGroup(t, works)
	for sock, want := range map[string]string{stuck: takeoverSilent, works: takeoverReady} {
		h := &csiHandoff{sock: sock}
		if got := h.word(); got != takeoverWaiting {
			t.Fatalf("before the socket has its name the status is %q", got)
		}
		h.named.Store(true)
		if got := h.word(); got != want {
			t.Errorf("the status is %q, want %q", got, want)
		}
	}
}
