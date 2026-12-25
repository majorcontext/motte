package main

import (
	"context"
	"fmt"
	"time"

	"go.majorcontext.com/motte/api"
)

// openPermit is how long the closed copy lets this server send objects and open it. A pass renews a permit in its last
// half.
const openPermit = time.Hour

// repoReopen is a move to a server with a closed copy of the repository. This server switches first and the copy opens
// after it, so no two servers take writes at one time.
type repoReopen struct {
	*repoMove
	copy      api.ClosedCopy
	permitted time.Time
}

func (m *repoReopen) run(ctx context.Context) error {
	move, err := m.near.admin.StartHomeMoveToCopy(ctx, m.path, m.to)
	if err != nil {
		return fmt.Errorf("start the move to the closed copy: %w", err)
	}
	if move.Closed == nil {
		return fmt.Errorf("a replica of this server can run an older release: replace every replica first")
	}
	m.copy = *move.Closed
	m.say("%s has a closed copy of %s, which this move opens again", m.to, m.path)
	listed := false
	for range moveHolds {
		if err := m.repoMove.copy(ctx, m.pass); err != nil {
			return err
		}
		if !listed {
			if err := m.lose(ctx, m.compare); reasonOf(err) == api.MoveNotProven {
				continue
			} else if err != nil {
				return err
			}
			listed = true
		}
		refs, rules, err := m.switchHome(ctx)
		if err != nil {
			return err
		}
		if refs != nil {
			return m.open(ctx, refs, rules)
		}
	}
	return fmt.Errorf("no switch in %d holds, because the repository changed. It works here as before. Run the command again at a quiet time", moveHolds)
}

func (m *repoReopen) compare(ctx context.Context, path string) (api.HomeOpenCheck, error) {
	return m.near.admin.CheckHomeMove(ctx, path, api.CheckHomeMove{Guards: m.guards, WithoutUpstream: m.withoutUpstream})
}

func (m *repoReopen) permit(ctx context.Context) error {
	from := m.clk.Now()
	if err := m.home.admin.PermitHomeOpen(ctx, m.path, api.PermitHomeOpen{Kid: m.copy.Kid, HomeID: m.copy.HomeID, Seconds: int(openPermit / time.Second)}); err != nil {
		return fmt.Errorf("permit the open at the home: %w", err)
	}
	m.permitted = from
	return nil
}

func (m *repoReopen) pass(ctx context.Context) (time.Duration, bool, error) {
	if m.clk.Now().Sub(m.permitted) > openPermit/2 {
		if err := m.permit(ctx); err != nil {
			return 0, false, err
		}
	}
	return m.repoMove.pass(ctx)
}

// switchHome holds the writes, sends the last pass and switches. It returns the refs and the rules of the switch, or no
// refs when a change here was faster.
func (m *repoReopen) switchHome(ctx context.Context) (refs map[string]string, rules api.RefRules, err error) {
	err = m.inHold(ctx, m.near, func() (stay bool, err error) {
		_, complete, err := m.pass(ctx)
		if err != nil {
			return false, fmt.Errorf("the last pass: %w. %s", err, goOn(err))
		}
		if !complete {
			return false, nil
		}
		here, err := m.near.refs(ctx)
		if err == nil {
			rules, err = m.near.rules(ctx, m.repo)
		}
		if err == nil {
			err = m.permit(ctx)
		}
		if err != nil {
			return false, fmt.Errorf("%w. %s", err, goOn(err))
		}
		m.sayOpening()
		err = m.near.admin.SwitchHomeMove(ctx, m.path, api.SwitchHomeMove{Home: m.to, Token: m.token, Rules: rules, Guards: m.guards, WithoutUpstream: m.withoutUpstream})
		switch why := reasonOf(err); {
		case err == nil:
			refs = here
			printGuards(m.out, m.guards)
			return true, nil
		case why == api.MoveLandsOpen, why == api.MoveRefsMoved, why == api.MoveHoldLost:
			m.say("no switch yet: %v", err)
			return false, nil
		case why != "":
			return false, fmt.Errorf("the switch is refused: %w. %s", err, goOn(err))
		}
		return true, fmt.Errorf("the switch gave no answer, so it can be done: %w. Run the command again now:\n  %s", err, m.again)
	})
	return refs, rules, err
}

func (m *repoMove) sayOpening() {
	m.say("this server gives %s to %s. NOBODY CAN PUSH until this command ends with \"opened\". Reads work. If it stops before that, run it again:\n  %s", m.path, m.to, m.again)
}

// open renews the permit first, because a run that goes on can come after its end. It repeats an open that gave no
// answer: each minute without a push counts.
func (m *repoReopen) open(ctx context.Context, refs map[string]string, rules api.RefRules) error {
	err := m.permit(ctx)
	// The copy can be open already, when only its answer was lost. The open names the ID, so it finds that out.
	if err == nil || reasonOf(err) == api.MoveNotClosed {
		if refs == nil {
			// The open gives the same refusal, and must not wait for a list that fails.
			_ = m.lose(ctx, m.compare)
		}
		err = m.tryOpen(func() error { return m.near.admin.OpenHomeMove(ctx, m.path) })
	}
	if err == nil {
		m.say("opened: the home of %s is %s", m.path, m.to)
		return m.check(ctx, m.home, "open", refs, rules)
	}
	if reasonOf(err) == api.MoveRefGoesBack {
		return fmt.Errorf("NOBODY CAN PUSH until the copy at %s is open, and it did not open: %w", m.to, err)
	}
	return fmt.Errorf("open the copy at %s: %w\nEverything of the repository is at this server and reads work, but NOBODY CAN PUSH until the copy is open. Run the command again when that server answers:\n  %s\nWhen that server is lost for ever, read \"Move a repository to the same home again\" in docs/operations.md", m.to, err, m.again)
}
