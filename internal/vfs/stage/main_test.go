package stage_test

import (
	"os"
	"testing"

	"go.majorcontext.com/tools/testcount"
)

func TestMain(m *testing.M) {
	if role := os.Getenv("STAGE_TEST_ROLE"); role != "" {
		os.Exit(runRole(role, os.Getenv("STAGE_TEST_DIR")))
	}
	os.Exit(testcount.Run(m))
}
