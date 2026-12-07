package d1

import (
	"context"
	"time"
)

func SwapSearchAt(s *Store, ctx context.Context, repo, ref string, expect int64, body []byte, named, retired []string, at, notAfter time.Time, now int64) (int64, error) {
	return s.swapSearch(ctx, repo, ref, expect, body, named, retired, at, notAfter, now)
}
