package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/api"
)

const (
	backUsage = "motte repo move --back --key FILE --kid KID --home-url URL --home-key FILE --home-kid KID --no-rollback PATH"

	backNoRollback = `motte repo move --back: this makes this server the home again. The other server closes its copy first, and
nobody can write the repository until the command has opened this server.
Replace every replica of both servers with a release that has this command first.
Read "Take a repository back" in docs/operations.md, then repeat the command with --no-rollback.`

	rekeyUsage = "motte repo rekey --from KID --to KID --not-opened PATH"

	rekeyDanger = `motte repo rekey: this lets another key take a repository back from this closed home.
DANGER: if the server of the old key has opened the repository already, the new key makes a second home. Then two servers
take writes for one repository, and nothing joins them again.
First ask the server that took the repository back: GET /v1/repos/PATH there must still show "home" with the name of this
server. Then repeat the command with --not-opened.`
)

// repoBack is one run of `motte repo move --back`: near takes the repository back from home. Every step can be the last
// one.
type repoBack struct{ *repoMove }

func (m *repoBack) run(ctx context.Context) error {
	at, err := m.near.admin.HomeReturn(ctx, m.path)
	switch {
	case reasonOf(err) == api.MoveHomeHere:
		m.say("the home of %s is this server already", m.path)
		return m.check(ctx, m.near, "open", nil, api.RefRules{})
	case err != nil:
		return fmt.Errorf("read the state of the home: %w", err)
	case at.Closed:
		m.sayClosed(at.Home)
		// The open gives the same refusal, and must not wait for a list that fails.
		_ = m.lose(ctx, m.near.admin.CheckHomeReturn)
		return m.open(ctx, nil, api.RefRules{})
	}
	if _, err := m.home.admin.StartHomeReturn(ctx, m.path, at.Kid); err != nil {
		return fmt.Errorf("start the move back at the home: %w", err)
	}
	rules, err := m.home.rules(ctx, m.repo)
	if err != nil {
		return fmt.Errorf("read the ref rules of the home: %w", err)
	}
	if !sameRules(at.Rules, rules) {
		m.say("the ref rules of %s win: protected %q, fixed %q. This server had protected %q, fixed %q", at.Home, rules.Protected, rules.Fixed, at.Rules.Protected, at.Rules.Fixed)
	}
	for i := range moveHolds {
		if err := m.copy(ctx, m.pass); err != nil {
			return err
		}
		if i == 0 {
			if err := m.lose(ctx, m.near.admin.CheckHomeReturn); err != nil {
				return err
			}
		}
		refs, rules, err := m.closeHome(ctx, at.Home)
		if err != nil {
			return err
		}
		if refs != nil {
			m.sayClosed(at.Home)
			return m.open(ctx, refs, rules)
		}
	}
	return fmt.Errorf("the home is not closed after %d holds, because the repository changed. It works as before. Run the command again at a quiet time", moveHolds)
}

func (m *repoBack) sayClosed(home string) {
	m.say("%s is closed for %s. NOBODY CAN WRITE THE REPOSITORY until this command ends with \"opened\". If it stops before that, run it again:\n  %s", home, m.path, m.again)
}

func (m *repoBack) pass(ctx context.Context) (time.Duration, bool, error) {
	from := m.clk.Now()
	pass, err := m.near.admin.PassHomeReturn(ctx, m.path)
	took := m.clk.Now().Sub(from)
	if err == nil {
		m.say("pass: %d refs, %d proven, complete %t, %v", pass.Refs, pass.Proven, pass.Complete, took.Round(time.Millisecond))
	}
	return took, pass.Complete, err
}

// closeHome holds the writes at the home, sends the last pass and closes the home. It returns the refs and the rules of
// the closed home, or no refs when a change there was faster.
func (m *repoBack) closeHome(ctx context.Context, home string) (refs map[string]string, rules api.RefRules, err error) {
	err = m.inHold(ctx, m.home, func() (stay bool, err error) {
		if _, complete, err := m.pass(ctx); err != nil {
			return false, fmt.Errorf("the last pass: %w. %s", err, goOn(err))
		} else if !complete {
			return false, nil
		}
		last, err := m.home.refs(ctx)
		if err == nil {
			rules, err = m.home.rules(ctx, m.repo)
		}
		if err != nil {
			return false, fmt.Errorf("read the refs and the rules of the home: %w. %s", err, goOn(err))
		}
		m.say("now %s closes for %s. From then on nobody can write the repository until this command ends with \"opened\". If it stops before that, run it again:\n  %s", home, m.path, m.again)
		err = m.near.admin.CloseHomeReturn(ctx, m.path, m.token)
		switch why := reasonOf(err); {
		case err == nil:
			refs = last
			return true, nil
		case why == api.MoveLandsOpen, why == api.MoveRefsMoved, why == api.MoveHoldLost:
			m.say("not closed yet: %v", err)
			return false, nil
		case why != "":
			return false, fmt.Errorf("the close is refused: %w. %s", err, goOn(err))
		}
		if at, asked := m.near.admin.HomeReturn(ctx, m.path); asked == nil && at.Closed {
			refs = last
			return true, nil
		}
		// A close without an answer can still arrive in the hold.
		return true, fmt.Errorf("the close gave no answer, so it can be done: %w. Run the command again now:\n  %s", err, m.again)
	})
	return refs, rules, err
}

func (m *repoBack) open(ctx context.Context, refs map[string]string, rules api.RefRules) error {
	open := func() error { return m.near.admin.OpenHomeReturn(ctx, m.path) }
	err := m.tryOpen(open)
	if reasonOf(err) == api.MoveNotProven {
		if err = m.copy(ctx, m.pass); err == nil {
			err = m.tryOpen(open)
		}
	}
	if reasonOf(err) == api.MoveRefGoesBack {
		return fmt.Errorf("NOBODY CAN WRITE THE REPOSITORY until this server is open, and it did not open: %w", err)
	}
	if err != nil {
		return fmt.Errorf("open this server: %w\nNOBODY CAN WRITE THE REPOSITORY until this server is open. Run the command again:\n  %s", err, m.again)
	}
	m.say("opened: the home of %s is this server", m.path)
	return m.check(ctx, m.near, "open", refs, rules)
}

// tryOpen repeats an open that gave no answer, because each minute without a home counts.
func (m *repoMove) tryOpen(open func() error) (err error) {
	for range moveHolds {
		err = open()
		switch why := reasonOf(err); {
		case err == nil, why == api.MoveHomeHere:
			return nil
		case why != "":
			return err
		}
	}
	return err
}

func sameRules(a, b api.RefRules) bool {
	return slices.Equal(a.Protected, b.Protected) && slices.Equal(a.Fixed, b.Fixed)
}

var plainWord = regexp.MustCompile(`^[0-9A-Za-z_./:@%+=,-]+$`)

// moveAgain is the command of args for a shell. It names the files of the keys and of the headers, never what is in them.
func moveAgain(args []string, getenv func(string) string) string {
	quote := func(s string) string {
		if plainWord.MatchString(s) {
			return s
		}
		return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
	}
	var words []string
	for _, name := range []string{"MOTTE_URL", headersFileEnv, homeHeadersFileEnv} {
		if v := getenv(name); v != "" {
			words = append(words, name+"="+quote(v))
		}
	}
	words = append(words, "motte", "repo", "move")
	for _, arg := range args {
		words = append(words, quote(arg))
	}
	return strings.Join(words, " ")
}

// runRepoRekey closes a closed repository towards another key of the server that takes it back.
func runRepoRekey(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("repo rekey", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var k api.RekeyHome
	fs.StringVar(&k.Kid, "from", "", "key ID that the repository is closed towards")
	fs.StringVar(&k.Next, "to", "", "key ID of another key of the same server")
	checked := fs.Bool("not-opened", false, "the other server was asked, and its home of the repository is still this server")
	if fs.Parse(args) != nil || fs.NArg() != 1 || k.Kid == "" || k.Next == "" {
		fmt.Fprintln(stderr, "usage: MOTTE_URL=... MOTTE_TOKEN=... "+rekeyUsage)
		return 2
	}
	if !*checked {
		fmt.Fprintln(stderr, rekeyDanger)
		return 2
	}
	c, code := newClient(getenv, stderr, rekeyUsage)
	if c == nil {
		return code
	}
	if err := c.RekeyHome(ctx, fs.Arg(0), k); err != nil {
		fmt.Fprintln(stderr, "motte repo rekey:", err)
		return 1
	}
	fmt.Fprintf(stdout, "%s is closed towards the key %s. Now run motte repo move --back with that key at the other server\n", fs.Arg(0), k.Next)
	return 0
}
