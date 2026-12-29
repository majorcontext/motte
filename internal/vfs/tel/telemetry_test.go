package tel

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"testing"
)

func TestFailedRequestsAreLoggedWithoutTheirAddresses(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	refused := func(key string) error {
		return &url.Error{Op: "Get", URL: "https://store.test/" + key, Err: errors.New("refused by " + key[:3])}
	}
	err := fmt.Errorf("read: %w", errors.Join(refused("one-key"), &url.Error{Op: "Put", URL: "https://store.test/three-key", Err: refused("two-key")}))
	Telemetry{Logger: slog.New(slog.NewTextHandler(&out, nil))}.LogError(t.Context(), "failed", err)
	if got := out.String(); strings.Contains(got, "-key") || !strings.Contains(got, `read: Get: refused by one\nPut: Get: refused by two`) {
		t.Errorf("log = %s, want each failure without its address", got)
	}
}
