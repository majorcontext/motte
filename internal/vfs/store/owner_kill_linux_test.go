//go:build linux

package store_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"testing"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/internal/vfs/store"
)

const segOwnerEnv = "MOTTE_TEST_SEG_OWNER"

var killedBody = []byte("a blob in a segment that its owner never sealed")

func init() {
	root := os.Getenv(segOwnerEnv)
	if root == "" {
		return
	}
	o, err := store.OpenSegStore(filepath.Join(root, "seg"))
	if err != nil {
		os.Exit(2)
	}
	if _, err := o.Put([]store.SegBlob{store.NewSegBlob(killedBody)}); err != nil {
		os.Exit(3)
	}
	fmt.Println("held")
	_, _ = io.Copy(io.Discard, os.Stdin)
	os.Exit(0)
}

func TestAFollowerOfAKilledOwnerWritesNothingWhileItLivesAndRecoversItsOpenSegmentAfterTheKill(t *testing.T) {
	t.Parallel()
	if err := store.CanFollow(); err != nil {
		t.Skipf("this system cannot prove an owner: %v", err)
	}
	root := t.TempDir()
	cmd := testcount.Command(t, os.Args[0])
	cmd.Env = append(os.Environ(), segOwnerEnv+"="+root)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stdin.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	if line, err := bufio.NewReader(out).ReadString('\n'); err != nil || line != "held\n" {
		t.Fatalf("the owner said %q, %v", line, err)
	}
	c := store.NewCache(&countBlobs{}, root)
	if err := c.UseSegmentsFollowing(filepath.Join(t.TempDir(), "scratch")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	proof := store.ProveOwner(root, func() (int, bool) { return cmd.Process.Pid, true })
	if proof == nil {
		t.Fatal("the follower cannot prove the owner that holds the lock")
	}
	defer proof.Close()
	sha := store.NewSegBlob(killedBody).SHA()
	before := listing(t, root)
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Promote(gone, proof.Exited); !errors.Is(err, store.ErrNodeCacheOwned) {
		t.Fatalf("Promote while the owner lives = %v, want ErrNodeCacheOwned", err)
	}
	if _, ok := c.OpenHeld(sha); ok || !maps.Equal(listing(t, root), before) || proof.Gone() {
		t.Fatalf("while the owner lives the follower served its open segment, wrote in the cache, or took the owner for gone")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	if err := c.Promote(t.Context(), proof.Exited); err != nil {
		t.Fatalf("Promote after the kill: %v", err)
	}
	f, ok := c.OpenHeld(sha)
	if !ok {
		t.Fatal("the promoted cache lost the segment that the killed owner left open")
	}
	f.Close()
}

func TestAHandleThatIsNoPidfdIsAnErrorAndNotAnExit(t *testing.T) {
	t.Parallel()
	const fd = 1 << 20
	if err := store.WaitPidfd(t.Context(), fd); err == nil {
		t.Fatal("a closed descriptor counts as the exit of the owner")
	}
}
