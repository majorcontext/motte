package main

import (
	"bytes"
	"encoding/base64"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// Catches a record that says a claim is there when it is not, one that holds a part of the token, and a start that waits.
func TestTheRecordOfThePodTokenSaysWhichClaimsItHasAndNothingOfTheToken(t *testing.T) {
	t.Parallel()
	jwt := func(payload string) string {
		return "SECRETHEAD." + base64.RawURLEncoding.EncodeToString([]byte(payload)) + ".SECRETSIGN\n"
	}
	const pod, node = `"pod":{"name":"SECRETPOD","uid":"u1"}`, `"node":{"name":"n1","uid":"u2"}`
	for name, c := range map[string]struct{ token, want string }{
		"both":       {jwt(`{"kubernetes.io":{` + pod + `,` + node + `}}`), `outcome=read pod_claim=true node_claim=true node_matches=true`},
		"other node": {jwt(`{"kubernetes.io":{` + pod + `,"node":{"name":"SECRETNODE","uid":"u2"}}}`), `pod_claim=true node_claim=true node_matches=false`},
		"no node":    {jwt(`{"kubernetes.io":{` + pod + `}}`), `pod_claim=true node_claim=false node_matches=false`},
		"no uid":     {jwt(`{"kubernetes.io":{"node":{"name":"n1"}}}`), `pod_claim=false node_claim=false node_matches=false`},
		"no claims":  {jwt(`{"sub":"SECRETSUB"}`), `pod_claim=false node_claim=false`},
		"wrong type": {jwt(`{"kubernetes.io":"SECRETTYPE"}`), `outcome=error`},
		"not a JWT":  {"SECRETWORD", `outcome=error`},
		"not base64": {"SECRETHEAD.!SECRET!.SECRETSIGN", `outcome=error`},
		"too large":  {jwt(`{"pad":"` + strings.Repeat("x", maxPodToken) + `"}`), `at most 64 KiB`},
		"a FIFO":     {"", `not a regular file`},
	} {
		path := filepath.Join(t.TempDir(), "token")
		err := os.WriteFile(path, []byte(c.token), 0o600)
		if c.token == "" {
			err = errors.Join(os.Remove(path), syscall.Mkfifo(path, 0o600))
		}
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		logPodToken(slog.New(slog.NewTextHandler(&out, nil)), path, "n1")
		if got := out.String(); !strings.Contains(got, c.want) || strings.Contains(got, "SECRET") {
			t.Errorf("%s: the record is %q, want %q and nothing of the token", name, got, c.want)
		}
	}
}
