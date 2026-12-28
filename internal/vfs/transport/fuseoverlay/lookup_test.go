//go:build linux

package fuseoverlay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/layers"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	volattr "go.majorcontext.com/motte/volume"
)

// TestALayerLookupIsTriedAgainOnlyWithoutAnAnswer: a server that is away for a moment must not cost a workspace its
// layers, and one that stays away must not hold the mount.
func TestALayerLookupIsTriedAgainOnlyWithoutAnAnswer(t *testing.T) {
	t.Parallel()
	refused := &url.Error{Op: "Get", URL: "http://store.invalid", Err: syscall.ECONNREFUSED}
	hang := func(ctx context.Context, _ int) error { <-ctx.Done(); return ctx.Err() }
	always := func(err error) func(context.Context, int) error {
		return func(context.Context, int) error { return err }
	}
	first := func(n int, err error) func(context.Context, int) error {
		return func(_ context.Context, try int) error {
			if try <= n {
				return err
			}
			return nil
		}
	}
	for _, c := range []struct {
		name           string
		volume         string
		answer         func(ctx context.Context, try int) error
		limit          time.Duration
		mounted        int
		least, most    time.Duration
		log            string
		lookups, fails int64
	}{
		{"refused twice", "", first(2, refused), 0, 2, time.Millisecond, time.Second, "", 6, 0},
		{"a 503 once", "", first(1, &client.Error{Status: 503}), 0, 2, time.Millisecond, time.Second, "", 4, 0},
		{"refused always", "", always(refused), 0, 0, 4 * time.Second, 5 * time.Second, `"tries":8,"error":"Get \"http://store.invalid\": connection refused"`, 16, 2},
		{"refused, then no answer", "", func(ctx context.Context, try int) error {
			if try == 1 {
				return refused
			}
			return hang(ctx, try)
		}, 0, 0, 5 * time.Second, 5 * time.Second, `"tries":2,"error":"Get \"http://store.invalid\": connection refused"`, 4, 2},
		{"the base refused always", "base", always(refused), 0, 0, 4 * time.Second, 5 * time.Second, `"tries":`, 10, 2},
		{"a recorded layer refused always", "edits", always(refused), 0, 0, 4 * time.Second, 5 * time.Second, `"tries":8`, 8, 1},
		{"a canceled mount", "cancel", always(refused), time.Second, 0, time.Second, time.Second, `"tries":4`, 8, 2},
		{"a base after a slow layer", "slow", always(refused), 8 * time.Second, 1, 7 * time.Second, 7 * time.Second, `"tries":4`, 6, 1},
		{"no answer", "", hang, 0, 0, 5 * time.Second, 5 * time.Second, `"tries":1`, 2, 2},
		{"a mount with 4 s", "", always(refused), 4 * time.Second, 0, time.Second, 2 * time.Second, `"tries":5`, 10, 2},
		{"a 409", "", always(&client.Error{Status: 409}), 0, 0, 0, 0, `"tries":1`, 2, 2},
		{"no row", "no row", always(nil), 0, 0, 0, 0, "", 4, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				p, f := layerPlugin(t, "lock v1")
				var mu sync.Mutex
				tries := map[string]int{}
				base, err := layers.BaseKeyOf(layerDecl)
				must(t, err)
				base2, err := layers.BaseKeyOf(layerDecl2)
				must(t, err)
				f.lookup = func(ctx context.Context, key string) error {
					if (c.volume == "base" || c.volume == "slow") && key != base && key != base2 {
						return nil
					}
					mu.Lock()
					tries[key]++
					n := tries[key]
					mu.Unlock()
					return c.answer(ctx, n)
				}
				switch c.volume {
				case "no row", "base":
					f.rows = nil
				case "slow":
					delete(f.rows, keyFor(t, layerDecl2, "lock v1"))
					f.onOpen = func(cfg lower.Config) {
						if cfg.Tree != (gitpack.SHA{}) {
							time.Sleep(6 * time.Second)
						}
					}
				case "edits":
					must(t, os.MkdirAll(filepath.Join(f.volDir(), "upper", "edit"), 0o755))
					must(t, os.WriteFile(filepath.Join(f.volDir(), "base"), []byte(testCommit), 0o600))
					must(t, os.WriteFile(filepath.Join(f.volDir(), "layers"), []byte(keyOf(t, "lock v1")), 0o600))
				}
				f.layerEnv = &volattr.LayerEnv{Platform: "linux/amd64/glibc", Mount: "/work/app"}
				var logs bytes.Buffer
				exp := tracetest.NewInMemoryExporter()
				w := f.workspace(testCommit)
				w.Telemetry = tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
				ctx, span := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)).Tracer("t").Start(t.Context(), "publish")
				ctx, cancel := context.WithCancel(ctx)
				defer cancel()
				if c.volume == "cancel" {
					time.AfterFunc(c.limit, cancel)
				} else if c.limit > 0 {
					ctx, cancel = context.WithTimeout(ctx, c.limit)
					defer cancel()
				}
				start := time.Now()
				_, err = p.Attach(ctx, w)
				if c.volume == "edits" {
					wantKind(t, err, transport.ErrUnavailable)
				} else {
					must(t, err)
				}
				took := time.Since(start)
				span.End()
				if len(f.opened) != c.mounted || took < c.least || took > c.most {
					t.Errorf("%d layers after %v, want %d after %v to %v", len(f.opened), took, c.mounted, c.least, c.most)
				}
				failed := int64(0)
				for line := range strings.Lines(logs.String()) {
					if strings.Contains(line, `"msg":"the lookup of a layer failed"`) {
						if failed++; !strings.Contains(line, c.log) {
							t.Errorf("log %s, want %s", line, c.log)
						}
					}
				}
				if failed != c.fails {
					t.Errorf("%d lines of a failed lookup, want %d: %s", failed, c.fails, logs.String())
				}
				got := map[string]string{}
				for _, a := range exp.GetSpans()[0].Attributes {
					got[string(a.Key)] = a.Value.Emit()
				}
				if got["layer_lookups"] != fmt.Sprint(c.lookups) || got["layer_lookups_failed"] != fmt.Sprint(c.fails) {
					t.Errorf("span %v, want %d lookups, %d failed", got, c.lookups, c.fails)
				}
			})
		})
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestOnlyAMissingAnswerOrA5xxIsUnanswered: the errors are those of the real client, because a refusal whose body breaks
// off must stay a refusal.
func TestOnlyAMissingAnswerOrA5xxIsUnanswered(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		status int
		body   string
		cut    error
		grant  error
		want   bool
	}{
		{status: 409, body: `{"error":{"code":"vcs_claim_lost"}}`},
		{status: 403, body: `{"error"`, cut: io.ErrUnexpectedEOF},
		{status: 409, cut: syscall.ECONNRESET},
		{status: 302},
		{grant: errors.New("no key")},
		{status: 503, body: `{"error"`, cut: io.ErrUnexpectedEOF, want: true},
		{status: 200, body: `{"tree"`, cut: io.ErrUnexpectedEOF, want: true},
		{status: 0, want: true},
	} {
		st := &store.HTTPStore{BaseURL: "http://store.invalid", Grant: func(context.Context) (string, error) { return "g", c.grant }, Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if c.status == 0 {
				return nil, syscall.ECONNREFUSED
			}
			body := io.Reader(strings.NewReader(c.body))
			if c.cut != nil {
				body = io.MultiReader(body, iotest.ErrReader(c.cut))
			}
			return &http.Response{StatusCode: c.status, Header: http.Header{}, Body: io.NopCloser(body), Request: r}, nil
		})}}
		if _, err := st.Layer(t.Context(), strings.Repeat("a", 64)); err == nil || unanswered(err) != c.want {
			t.Errorf("%+v: unanswered(%v) = %v, want %v", c, err, !c.want, c.want)
		}
	}
}
