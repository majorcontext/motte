package upperstore

import (
	"testing"
	"time"
)

func TestTheRetryDelayStaysBetweenOneSecondAndOneMinute(t *testing.T) {
	t.Parallel()
	for n := range 100 {
		if d := retryDelay(n); d < time.Second || d > time.Minute {
			t.Fatalf("delay after %d failures: %v", n, d)
		}
	}
}
