package scan_test

import (
	"testing"

	"go.majorcontext.com/motte/search"
	"go.majorcontext.com/motte/search/scan"
	"go.majorcontext.com/motte/search/searchtest"
)

func TestScan(t *testing.T) {
	t.Parallel()
	searchtest.Run(t, func(_ *testing.T, tree search.Tree, _ search.Blobs) search.Index { return scan.New(tree) })
}
