package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/coder/quartz"
	"go.opentelemetry.io/otel/attribute"
)

func TestTheSpanOfARunThatEndsWithAnErrorNamesTheCause(t *testing.T) {
	t.Parallel()
	clk := quartz.NewMock(t)
	s := New(nil, nil, WithClock(clk))
	cut, done := s.stepCtx(t.Context(), time.Second)
	defer done()
	clk.Advance(time.Second).MustWait(t.Context())
	stopped, stop := context.WithCancel(t.Context())
	stop()
	for _, c := range []struct {
		ctx  context.Context
		err  error
		want string
	}{
		{t.Context(), nil, ""},
		{t.Context(), errNoMemory, ""},
		{cut, errStale, "lost_race"},
		{cut, context.Canceled, "time_budget"},
		{stopped, context.Canceled, "stopped"},
		{t.Context(), errors.New("the bucket refuses"), "failure"},
		{cut, errors.New("the bucket refuses"), "failure"},
	} {
		got := ""
		(&opCount{}).end(c.ctx, func(_ error, attrs ...attribute.KeyValue) {
			for _, a := range attrs {
				if a.Key == "cause" {
					got = a.Value.AsString()
				}
			}
		}, c.err)
		if got != c.want {
			t.Errorf("a run that ended with %v has the cause %q, want %q", c.err, got, c.want)
		}
	}
}
