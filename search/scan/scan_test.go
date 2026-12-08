package scan_test

import (
	"testing"

	"github.com/majorcontext/motte/search"
	"github.com/majorcontext/motte/search/scan"
	"github.com/majorcontext/motte/search/searchtest"
)

func TestScan(t *testing.T) {
	t.Parallel()
	searchtest.Run(t, func(_ *testing.T, tree search.Tree, _ search.Blobs) search.Index { return scan.New(tree) })
}
