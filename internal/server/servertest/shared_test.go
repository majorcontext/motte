package servertest

import (
	"os"
	"testing"

	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/tools/testcount"
)

func TestMain(m *testing.M) { os.Exit(testcount.Run(m)) }

func TestEveryCallerOfASharedServerSkipsWhenItsStartSkips(t *testing.T) {
	t.Parallel()
	start := Share(func(t testing.TB) *testserver.Server {
		t.Skip("no database")
		return nil
	})
	for _, caller := range []string{"first", "second"} {
		started := false
		t.Run(caller, func(t *testing.T) {
			start(t)
			started = true
		})
		if started {
			t.Errorf("the %s caller got a server that never started", caller)
		}
	}
}
