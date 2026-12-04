package transporttest

import (
	"os"
	"testing"
)

// SkipOrFail skips a kernel transport test that the host cannot run. MOTTE_TEST_REQUIRE_FUSE makes it fail instead,
// so a job that must run the suite never skips it silently.
func SkipOrFail(t *testing.T, why string) {
	t.Helper()
	if os.Getenv("MOTTE_TEST_REQUIRE_FUSE") != "" {
		t.Fatal(why)
	}
	t.Skip(why)
}
