package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/repos"
)

const (
	moveUsage = "motte repo move --to SERVER --key FILE --kid KID --home-url URL --home-key FILE --home-kid KID --no-rollback " + guardsUsage + " [--without-upstream] PATH"
	// moveHolds and moveHold bound the time in which one run stops the writes of the repository.
	moveHolds = 3
	moveHold  = 60 * time.Second
	// shortPass is the longest last pass after which the command holds the writes, so the pass in the hold ends well
	// before the hold does.
	shortPass = 15 * time.Second
	// rulesLife is how long after the start of a hold the command can change the ref rules of the home: with one Skew for
	// the clock of the home, no change arrives after the hold, when another run could have switched.
	rulesLife = moveHold - grant.Skew
)

const moveNoRollback = `motte repo move: a release before the moves ignores the hold and the home of the repository.
Replace every replica of both servers first. After this command no replica may run an older release.
Read "Move a repository to a home" in docs/operations.md, then repeat the command with --no-rollback.`

// moveSide is one of the two servers. Each call has a grant of its own, which its key signs for it alone.
type moveSide struct {
	admin, reader *client.Client
}

var errHoldOld = errors.New("the last steps took too long for a hold")

func newMoveSide(at, repo string, signer grant.Signer, now func() time.Time, opts []client.Option) moveSide {
	as := func(c grant.Claims) *client.Client {
		return signedClient(at, signer, c, func() time.Time { return now().Add(grant.MaxLife(c.Scope)) }, opts)
	}
	return moveSide{admin: as(grant.Claims{Scope: grant.ScopeOperator}), reader: as(grant.Claims{Scope: grant.ScopeRead, Repo: repo})}
}

func signedClient(at string, signer grant.Signer, c grant.Claims, end func() time.Time, opts []client.Option) *client.Client {
	return client.New(at, func(context.Context) (string, error) {
		c := c
		c.Exp = end().Unix()
		return signer.Mint(c)
	}, append(opts, clientOptions...)...)
}

// refs are the commits of the refs that a move takes.
func (s moveSide) refs(ctx context.Context) (map[string]string, error) {
	list, err := s.reader.Refs(ctx)
	out := map[string]string{}
	for _, ref := range list {
		if !strings.HasPrefix(ref.Name, "refs/upstream/") {
			out[ref.Name] = ref.Commit
		}
	}
	return out, err
}

func (s moveSide) rules(ctx context.Context, repo string) (api.RefRules, error) {
	protected, err := s.admin.ProtectedRefs(ctx, repo)
	if err != nil {
		return api.RefRules{}, err
	}
	fixed, err := s.admin.FixedRefs(ctx, repo)
	return api.RefRules{Protected: protected, Fixed: fixed}, err
}

// repoMove is one run of `motte repo move`. Every step can be the last one: the next run goes on from what it finds.
type repoMove struct {
	near, home moveSide
	// ruler changes the ref rules of the home until rulesEnd.
	ruler                 *client.Client
	rulesEnd              time.Time
	path, repo, to, token string
	// again is the command that goes on.
	again           string
	guards          api.HomeGuards
	withoutUpstream bool
	clk             clock.Clock
	out             io.Writer
}

func runRepoMove(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer, clk clock.Clock, token string) int {
	fs := flag.NewFlagSet("repo move", flag.ContinueOnError)
	fs.SetOutput(stderr)
	m := &repoMove{clk: clk, token: token, out: stdout, again: moveAgain(args, getenv)}
	fs.StringVar(&m.to, "to", "", "name of the new home, from MOTTE_HOMES of this server")
	key := fs.String("key", "", "PKCS#8 PEM file of a key that this server trusts for operator and read")
	kid := fs.String("kid", "", "key ID of --key")
	homeURL := fs.String("home-url", "", "URL of the new home")
	homeKey := fs.String("home-key", "", "PKCS#8 PEM file of another key, which the home trusts for operator and read")
	homeKid := fs.String("home-kid", "", "key ID of --home-key")
	accepted := fs.Bool("no-rollback", false, "accept that no replica may run an older release from now on, and with --back that the home closes")
	back := fs.Bool("back", false, "make this server the home again")
	fs.BoolVar(&m.withoutUpstream, "without-upstream", false, "leave the refs under refs/upstream/ behind")
	guards := guardFlags(fs)
	if fs.Parse(args) != nil || fs.NArg() != 1 || slices.Contains([]string{*key, *kid, *homeURL, *homeKey, *homeKid, getenv("MOTTE_URL")}, "") ||
		*back == (m.to != "") || *back && (m.withoutUpstream || flagGiven(fs, "forward") || flagGiven(fs, "fixed")) {
		fmt.Fprintln(stderr, "usage: MOTTE_URL=... "+moveUsage+"\n       MOTTE_URL=... "+backUsage)
		return 2
	}
	do := m.run
	if *back {
		do = (&repoBack{m}).run
	}
	if !*accepted {
		fmt.Fprintln(stderr, map[bool]string{false: moveNoRollback, true: backNoRollback}[*back])
		return 2
	}
	m.path, m.repo, m.guards = fs.Arg(0), repos.Text(fs.Arg(0)), guards()
	if err := m.connect(getenv, *key, *kid, *homeURL, *homeKey, *homeKid); err != nil {
		fmt.Fprintln(stderr, "motte repo move:", err)
		return 2
	}
	if err := do(ctx); err != nil {
		fmt.Fprintln(stderr, "motte repo move:", err)
		where := "the server " + m.to
		if *back {
			where = "this server"
		}
		printBack(stderr, err, where, m.again)
		return 1
	}
	return 0
}

// connect refuses one key for both servers: either server could then use the grant that it gets at the other one.
func (m *repoMove) connect(getenv func(string) string, key, kid, homeURL, homeKey, homeKid string) error {
	near, err := loadSigner(key, kid)
	if err != nil {
		return err
	}
	home, err := loadSigner(homeKey, homeKid)
	if err != nil {
		return err
	}
	if slices.Equal(near.Key.Public().Raw(), home.Key.Public().Raw()) {
		return errors.New("--key and --home-key are the same key: use a different one for each server")
	}
	if strings.TrimRight(getenv("MOTTE_URL"), "/") == strings.TrimRight(homeURL, "/") {
		return errors.New("--home-url and MOTTE_URL are the same server")
	}
	nearOpts, err := httpOptions(getenv, headersFileEnv)
	if err != nil {
		return err
	}
	homeOpts, err := httpOptions(getenv, homeHeadersFileEnv)
	if err != nil {
		return err
	}
	now := func() time.Time { return m.clk.Now() }
	m.near = newMoveSide(getenv("MOTTE_URL"), m.repo, near, now, nearOpts)
	m.home = newMoveSide(homeURL, m.repo, home, now, homeOpts)
	m.ruler = signedClient(homeURL, home, grant.Claims{Scope: grant.ScopeOperator}, func() time.Time { return m.rulesEnd }, homeOpts)
	return nil
}

func (m *repoMove) say(format string, args ...any) { fmt.Fprintf(m.out, format+"\n", args...) }

func (m *repoMove) run(ctx context.Context) error {
	repo, err := m.near.admin.Repo(ctx, m.path)
	switch {
	case err != nil:
		return err
	case repo.Home == m.to && repo.Opening != nil:
		m.sayOpening()
		return (&repoReopen{repoMove: m, copy: *repo.Opening}).open(ctx, nil, api.RefRules{})
	case repo.Home == m.to:
		m.say("the home of %s is %s already", m.path, m.to)
		return m.check(ctx, m.home, "switch", nil, api.RefRules{})
	case repo.Home != "":
		return fmt.Errorf("the home of %s is the server %q", m.path, repo.Home)
	}
	if _, err := m.near.refs(ctx); err != nil {
		return fmt.Errorf("read the refs of this server: %w", err)
	}
	if here, err := m.near.rules(ctx, m.repo); err != nil {
		return fmt.Errorf("read the ref rules of this server: %w", err)
	} else if i := slices.IndexFunc(here.Protected, func(p string) bool { return strings.HasPrefix(p, "refs/heads/") }); i >= 0 {
		return fmt.Errorf("this server has the protected pattern %q, which matches no branch and which the home refuses. This command changes nothing. Remove it here, or send it without refs/heads/, then run the command again", here.Protected[i])
	}
	if there, err := m.home.admin.Repo(ctx, m.path); err != nil && !errors.Is(err, client.ErrNotFound) {
		return fmt.Errorf("read the repository at the home: %w", err)
	} else if err == nil && there.Home != "" {
		return (&repoReopen{repoMove: m}).run(ctx)
	}
	if err := m.home.admin.PutRepo(ctx, m.path, api.PutRepoRequest{Name: repo.Name, Owner: repo.Owner}); err != nil {
		return fmt.Errorf("create the repository at the home: %w", err)
	}
	if _, err := m.home.refs(ctx); err != nil {
		return fmt.Errorf("read the refs of the home: %w", err)
	}
	if _, err := m.near.admin.StartHomeMove(ctx, m.path, m.to); errors.Is(err, client.ErrNotFound) {
		return fmt.Errorf("start the move: %w: a replica of this server can run an older release: replace every replica first", err)
	} else if err != nil {
		return fmt.Errorf("start the move: %w", err)
	}
	freed := false
	for range moveHolds {
		err := m.copy(ctx, m.pass)
		if !freed && reasonOf(err) == api.MoveHomeRules {
			if err := m.freeRules(ctx); err != nil {
				return err
			}
			freed = true
			continue
		}
		if err != nil {
			return err
		}
		refs, rules, err := m.switchHome(ctx)
		if err != nil {
			return err
		}
		if refs != nil {
			m.say("switched: the home of %s is %s", m.path, m.to)
			printGuards(m.out, m.guards)
			return m.check(ctx, m.home, "switch", refs, rules)
		}
	}
	return fmt.Errorf("no switch in %d holds, because the repository changed. It works here as before. Run the command again at a quiet time", moveHolds)
}

// copy sends passes until a complete one was short enough for a hold.
func (m *repoMove) copy(ctx context.Context, send func(context.Context) (time.Duration, bool, error)) error {
	for slow := 0; slow < moveHolds; {
		took, complete, err := send(ctx)
		switch {
		case err != nil:
			return fmt.Errorf("copy the refs: %w. %s", err, goOn(err))
		case !complete:
		case took <= shortPass:
			return nil
		default:
			slow++
		}
	}
	return fmt.Errorf("a pass takes more than %v, too long for a hold of %v. The repository works here as before. Run the command again at a quiet time", shortPass, moveHold)
}

func (m *repoMove) pass(ctx context.Context) (time.Duration, bool, error) {
	from := m.clk.Now()
	pass, err := m.near.admin.PassHomeMove(ctx, m.path, api.PassHomeMove{WithoutUpstream: m.withoutUpstream})
	took := m.clk.Now().Sub(from)
	if err == nil {
		m.say("pass: %d refs, %d set, %d removed, complete %t, %v", pass.Refs, pass.Set, pass.Removed, pass.Complete, took.Round(time.Millisecond))
	}
	return took, pass.Complete, err
}

// inHold runs do while this run holds the writes at the server at. do says whether the hold must stay until its own end, because a call
// without an answer can still arrive.
func (m *repoMove) inHold(ctx context.Context, at moveSide, do func() (stay bool, err error)) error {
	m.rulesEnd = m.clk.Now().Add(rulesLife)
	if err := at.admin.HoldHomeMove(ctx, m.path, api.HoldHomeMove{Token: m.token, Seconds: int(moveHold / time.Second)}); err != nil {
		if reasonOf(err) == api.MoveHoldLost {
			return fmt.Errorf("another run of this command holds the writes, or one that was cut did: %w. Run the command again in a minute", err)
		}
		return fmt.Errorf("hold the writes: %w. If the hold began, it ends by itself within %v", err, moveHold)
	}
	stay, err := do()
	if stay {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shortPass)
	defer cancel()
	if end := at.admin.HoldHomeMove(ctx, m.path, api.HoldHomeMove{Token: m.token}); end != nil && err == nil {
		err = fmt.Errorf("end the hold: %w. It ends by itself within %v", end, moveHold)
	}
	return err
}

// ownRules returns the ref rules of here. It refuses a home with other ones, which are not from a move.
func (m *repoMove) ownRules(ctx context.Context) (api.RefRules, error) {
	here, err := m.near.rules(ctx, m.repo)
	if err != nil {
		return here, err
	}
	there, err := m.home.rules(ctx, m.repo)
	if err != nil {
		return here, err
	}
	for _, c := range []struct {
		kind        string
		here, there []string
	}{{"protected", here.Protected, there.Protected}, {"fixed", here.Fixed, there.Fixed}} {
		if len(c.there) > 0 && !slices.Equal(c.here, c.there) {
			return here, fmt.Errorf("the home has the %s refs %q and this server has %q, which are not the ones that a move sets. This command changes nothing there. Find out who set them, remove them at the home, then run the command again", c.kind, c.there, c.here)
		}
	}
	return here, nil
}

// setRules changes the rules of the home, in a hold. Without an answer to it the hold must stay.
func (m *repoMove) setRules(ctx context.Context, r api.RefRules) (stay bool, err error) {
	if !m.clk.Now().Before(m.rulesEnd) {
		return false, errHoldOld
	}
	if err = m.ruler.SetProtectedRefs(ctx, m.repo, r.Protected); err == nil {
		err = m.ruler.SetFixedRefs(ctx, m.repo, r.Fixed)
	}
	if err != nil {
		return true, fmt.Errorf("change the ref rules of the home: %w. The writes here work again within %v. Nothing is lost. Run the command again after that", err, moveHold)
	}
	return false, nil
}

// freeRules removes the ref rules of the home, which a run that ended before its switch leaves there. A pass looks at
// the refs before it meets a rule, so every ref there is one of this move, and the last hold sets the rules again.
func (m *repoMove) freeRules(ctx context.Context) error {
	return m.inHold(ctx, m.near, func() (bool, error) {
		rules, err := m.ownRules(ctx)
		if err != nil {
			return false, err
		}
		m.say("the home has the rules of here already, which stop the copy: removed until the end, protected %q, fixed %q", rules.Protected, rules.Fixed)
		return m.setRules(ctx, api.RefRules{Protected: []string{}, Fixed: []string{}})
	})
}

// switchHome holds the writes, sends the last pass, sets the rules at the home and switches. It returns the refs and the
// rules of the switch, or no refs when a change here was faster.
func (m *repoMove) switchHome(ctx context.Context) (refs map[string]string, rules api.RefRules, err error) {
	err = m.inHold(ctx, m.near, func() (stay bool, err error) {
		_, complete, err := m.pass(ctx)
		if err != nil {
			return false, fmt.Errorf("the last pass: %w. %s", err, goOn(err))
		}
		if !complete {
			return false, nil
		}
		here, err := m.near.refs(ctx)
		if err != nil {
			return false, err
		}
		there, err := m.home.refs(ctx)
		if err != nil {
			return false, err
		}
		if !maps.Equal(here, there) {
			return false, fmt.Errorf("the refs at --home-url are not the ones that this server put at %q: check that both name one server", m.to)
		}
		if rules, err = m.ownRules(ctx); err != nil {
			return false, err
		}
		if stay, err := m.setRules(ctx, rules); errors.Is(err, errHoldOld) {
			m.say("no switch yet: %v", err)
			return false, nil
		} else if err != nil {
			return stay, err
		}
		err = m.near.admin.SwitchHomeMove(ctx, m.path, api.SwitchHomeMove{Home: m.to, Token: m.token, Rules: rules, Guards: m.guards, WithoutUpstream: m.withoutUpstream})
		switch why := reasonOf(err); {
		case err == nil:
			refs = here
			return true, nil
		case why == api.MoveLandsOpen, why == api.MoveRefsMoved, why == api.MoveHoldLost:
			m.say("no switch yet: %v", err)
			return false, nil
		case why != "":
			return false, fmt.Errorf("the switch is refused: %w. %s", err, goOn(err))
		}
		// The rules at the home must stay too: they can be the ones of the switched repository.
		return true, fmt.Errorf("the switch gave no answer, so it can be done: %w. Run the command again to learn it", err)
	})
	return refs, rules, err
}

// check reads the refs through this server once and the rules of the home, which is now at, after the step: a switch or
// an open. Without want it only prints both.
func (m *repoMove) check(ctx context.Context, at moveSide, step string, want map[string]string, rules api.RefRules) error {
	got, err := m.near.refs(ctx)
	if err != nil {
		return fmt.Errorf("the %s is done, but a read of the refs through this server fails: %w", step, err)
	}
	there, err := at.rules(ctx, m.repo)
	if err != nil {
		return fmt.Errorf("the %s is done, but a read of the ref rules of the home fails: %w", step, err)
	}
	m.say("ref rules of the home: protected %q, fixed %q", there.Protected, there.Fixed)
	if want == nil {
		m.say("%d refs", len(got))
		return nil
	}
	differ := 0
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if got[name] != want[name] {
			differ++
			m.say("%s is at %q, and was at %s in the %s", name, got[name], want[name], step)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(got)) {
		if _, known := want[name]; !known {
			differ++
			m.say("%s is at the home, and was not in the %s: it is at %s", name, step, got[name])
		}
	}
	same := true
	for _, l := range []struct {
		kind      string
		got, want []string
	}{{"protected", there.Protected, rules.Protected}, {"fixed", there.Fixed, rules.Fixed}} {
		if !slices.Equal(l.got, l.want) {
			same = false
			m.say("the %s refs of the home are %q, and were %q in the %s", l.kind, l.got, l.want, step)
		}
	}
	if !same {
		return fmt.Errorf("the %s is done, and the ref rules of the home differ from it since. Find out who changed them, or set them there again", step)
	}
	if differ > 0 {
		return fmt.Errorf("the %s is done, and %d refs differ from it since. A push after it does that. A ref that was deleted during the move can come back too, and a delete repairs it. Look at each one", step, differ)
	}
	m.say("%d refs, each as in the %s", len(want), step)
	return nil
}

// goOn says when to run the command again. A step without an answer keeps the move for 2 minutes.
func goOn(err error) string {
	const again = "The repository works as before. Run the command again "
	switch reasonOf(err) {
	case api.MoveStepRuns, api.MoveStepLost:
		return again + "after that time"
	case "":
		return "Nothing is lost. " + again + "in 2 minutes"
	}
	return again + "when that is solved"
}

func reasonOf(err error) api.MoveReason {
	var refused *client.Error
	if !errors.As(err, &refused) || refused.Code != api.CodeHomeMoveRefused {
		return ""
	}
	why, _ := refused.Details["reason"].(string)
	return api.MoveReason(why)
}

// newMoveToken names one run, so two runs at a time never share a hold.
func newMoveToken() string { return rand.Text() }

// runRepoAbandonMove ends a move here and says what is left at the home.
func runRepoAbandonMove(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	const usage = "motte repo abandon-move PATH"
	if len(args) != 1 || strings.HasPrefix(args[0], "-") {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	c, code := newClient(getenv, stderr, usage)
	if c == nil {
		return code
	}
	gone, err := c.AbandonHomeMove(ctx, args[0])
	if err != nil {
		fmt.Fprintln(stderr, "motte repo abandon-move:", err)
		return 1
	}
	fmt.Fprintf(stdout, "ended the move of %s to %s. The repository there stays, with %d refs of the move: %s\n", args[0], gone.Home, len(gone.Left), strings.Join(gone.Left, " "))
	fmt.Fprintln(stdout, "Another move to that server needs the repository there as its create left it: main alone, at its first commit.")
	return 0
}
