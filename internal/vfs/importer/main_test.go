package importer

import (
	"os"
	"testing"

	"go.majorcontext.com/tools/testcount"
)

// TestMain hides the git config of the machine from every git process of the tests, also from one that the code under
// test starts: a config with many includes makes each start slow, and a setting in it can change a result.
func TestMain(m *testing.M) {
	for k, v := range map[string]string{"GIT_CONFIG_GLOBAL": os.DevNull, "GIT_CONFIG_NOSYSTEM": "1"} {
		if err := os.Setenv(k, v); err != nil {
			panic(err)
		}
	}
	gitBounds = append(gitBounds, "-c", "url.file://.insteadOf=https://fixture.test", "-c", "protocol.file.allow=always")
	os.Exit(testcount.Run(m))
}
