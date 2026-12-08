package repocheck

import (
	"os"
	"testing"

	"go.majorcontext.com/tools/seams"
	"go.majorcontext.com/tools/testcount"
)

func TestMain(m *testing.M) { os.Exit(testcount.Run(m)) }

func TestRepositorySeams(t *testing.T) {
	t.Parallel()
	seams.CheckRepository(t, "../..")
}
