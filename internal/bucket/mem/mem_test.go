package mem

import (
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/buckettest"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	buckettest.Run(t, func(*testing.T) bucket.Store { return New() }, buckettest.Caps{ConditionalDelete: true})
}
