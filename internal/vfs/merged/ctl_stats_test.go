package merged_test

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/tel"
)

func TestControlCallsOfMergedAreCountedWithTheirStoreCalls(t *testing.T) {
	t.Parallel()
	var logs lockedBuffer
	x, conn, rd := startDaemonWith(t, tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil)), Corr: tel.Correlation{WorkspaceID: "merged-ctl-stats"}})
	send := func(line string) map[string]any {
		t.Helper()
		_, err := fmt.Fprintln(conn, line)
		ok(t, err)
		got, err := rd.ReadBytes('\n')
		ok(t, err)
		var ans map[string]any
		ok(t, json.Unmarshal(got, &ans))
		return ans
	}
	send(`{"op":"put","type":"blob","data":"eA=="}`)
	send(`{"op":"opheads"}`)
	send(`{"op":"opheads","cached":true}`)
	calls, _ := send(`{"op":"stats"}`)["calls"].(map[string]any)
	for kind, want := range map[string]float64{"ctl_put": 1, "ctl_opheads": 2, "store_object_put": 1} {
		if c, _ := calls[kind].(map[string]any); c["count"] != want {
			t.Errorf("stats answer calls[%s] = %v, want count %v", kind, calls[kind], want)
		}
	}
	x.base.Close()
	rec := statsOf(t, logs.String(), "merged-ctl-stats")
	for k, want := range map[string]float64{"ctl_put_count": 1, "ctl_opheads_count": 2, "store_object_put_count": 1, "store_op_heads_get_count": 1, "store_op_heads_cached_count": 1} {
		if rec[k] != want {
			t.Errorf("%s = %v, want %v", k, rec[k], want)
		}
	}
}
