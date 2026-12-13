//go:build linux

package csi

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go.majorcontext.com/motte/internal/vfs/store"
)

func servePlugin(t *testing.T, p *NodePlugin, name, sock string) chan error {
	return servePluginCtx(t.Context(), t, p, name, sock, func() {})
}

func servePluginCtx(ctx context.Context, t *testing.T, p *NodePlugin, name, sock string, after func()) chan error {
	t.Helper()
	p.DriverName, p.SweepCache = name, func(string) {}
	done := make(chan error, 1)
	go func() { err := p.Serve(ctx, sock); after(); done <- err }()
	return done
}

func nameOn(ctx context.Context, conn *grpc.ClientConn) (string, error) {
	r, err := csi.NewIdentityClient(conn).GetPluginInfo(ctx, &csi.GetPluginInfoRequest{}, grpc.WaitForReady(true))
	if err != nil {
		return "", err
	}
	return r.Name, nil
}

func clientTo(t *testing.T, sock string, pre net.Conn) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///csi", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			if c := pre; c != nil {
				pre = nil
				return c, nil
			}
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		}))
	must(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestTheEndpointIsLiveOnlyWhereAProcessAnswers(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "e.sock")
	if live, err := EndpointLive(path); live || err != nil {
		t.Fatalf("no socket: live %v, error %v", live, err)
	}
	ln, err := net.Listen("unix", path)
	must(t, err)
	if live, err := EndpointLive(path); !live || err != nil {
		t.Fatalf("a served socket: live %v, error %v", live, err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	must(t, ln.Close())
	if live, err := EndpointLive(path); live || err != nil {
		t.Fatalf("a stale socket: live %v, error %v", live, err)
	}
	file := filepath.Join(dir, "f")
	must(t, os.WriteFile(file, nil, 0o600))
	if _, err := EndpointLive(file); err == nil {
		t.Fatal("a file that is no socket answered no error")
	}
}

func TestEndingRunsOnceWhileThePluginStillHoldsTheCacheAndTheEndpoint(t *testing.T) {
	t.Parallel()
	p, _, _ := newPlugin(t)
	sock := filepath.Join(p.StateDir, "s.sock")
	runs, held, live := 0, false, false
	p.Ending = func() {
		runs++
		held, _ = store.NodeCacheHeld(filepath.Join(p.StateDir, "cache"))
		live, _ = EndpointLive(sock)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := servePluginCtx(ctx, t, p, "d", sock, func() {})
	conn := clientTo(t, sock, nil)
	if _, err := nameOn(ctx, conn); err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done
	if runs != 1 || !held || !live {
		t.Fatalf("Ending ran %d times, with the cache held %v and the endpoint live %v", runs, held, live)
	}
}
