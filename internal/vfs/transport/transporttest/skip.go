package transporttest

import (
	"os"
	"testing"
)

// SkipOrFail skips a kernel transport test that the host cannot run. A non-empty environment variable requireEnv
// makes it fail instead, so a job that must run the suite never skips it silently.
func SkipOrFail(t *testing.T, requireEnv, why string) {
	t.Helper()
	if os.Getenv(requireEnv) != "" {
		t.Fatal(why)
	}
	t.Skip(why)
}
