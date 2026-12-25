package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
)

// lose prints the refs without a guard that the open moves back or removes. No guard stops these, so the person who runs the
// command must see them before.
func (m *repoMove) lose(ctx context.Context, check func(context.Context, string) (api.HomeOpenCheck, error)) error {
	out, err := check(ctx, m.path)
	switch {
	case errors.Is(err, client.ErrNotFound):
		return fmt.Errorf("compare the refs: %w: a replica of this server can run an older release: replace every replica first", err)
	case err != nil:
		return fmt.Errorf("compare the refs: %w. %s", err, goOn(err))
	}
	for _, ref := range out.Refs {
		m.say("no guard keeps %s", backLine(ref))
	}
	if out.More+out.Left > 0 {
		m.say("%d more refs without a guard go back or away, and %d were not compared in time", out.More, out.Left)
	}
	return nil
}

func backLine(ref api.RefBack) string {
	switch {
	case ref.To != "":
		return fmt.Sprintf("%s: it goes from %s to %s (%s)", ref.Name, ref.From, ref.To, ref.Reason)
	case ref.SeenAt != nil:
		return fmt.Sprintf("%s: it was at %s and is gone. This server saw it last at %s, at commit %s", ref.Name, ref.From, ref.SeenAt.UTC().Format(time.RFC3339), ref.Last)
	}
	return fmt.Sprintf("%s: it was at %s and is gone", ref.Name, ref.From)
}

// printBack prints the commands that accept what err refuses. where is the server that must get them.
func printBack(w io.Writer, err error, where, again string) {
	var refused *client.Error
	if !errors.As(err, &refused) {
		return
	}
	refs, more := refused.RefsBack()
	if len(refs) == 0 {
		return
	}
	for _, ref := range refs {
		fmt.Fprintf(w, "  %s\n    %s\n", backLine(ref), ref.Accept)
	}
	if more > 0 {
		fmt.Fprintf(w, "  and %d more, which the next run names\n", more)
	}
	fmt.Fprintf(w, "Commits can be lost here. First find out why each ref goes back. When that is right, run its command at %s. Then run this command again:\n  %s\n", where, again)
}
