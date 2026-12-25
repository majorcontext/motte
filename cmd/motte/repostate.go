package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/repos"
)

const (
	stateUsage = "motte repo state --key FILE --kid KID --home-url URL --home-key FILE --home-kid KID PATH"

	keepClosed     = "Keep both servers closed to people, and ask a developer."
	unlessRestored = "People can work, unless a server came back from a backup."
	ifRestored     = "This holds only when neither server came back from a backup. When one did, or you do not know: " + keepClosed
)

func runRepoState(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer, clk clock.Clock) int {
	fs := flag.NewFlagSet("repo state", flag.ContinueOnError)
	fs.SetOutput(stderr)
	key := fs.String("key", "", "PKCS#8 PEM file of a key that this server trusts for operator")
	kid := fs.String("kid", "", "key ID of --key")
	homeURL := fs.String("home-url", "", "URL of the other server")
	homeKey := fs.String("home-key", "", "PKCS#8 PEM file of another key, which the other server trusts for operator")
	homeKid := fs.String("home-kid", "", "key ID of --home-key")
	if fs.Parse(args) != nil || fs.NArg() != 1 || slices.Contains([]string{*key, *kid, *homeURL, *homeKey, *homeKid, getenv("MOTTE_URL")}, "") {
		fmt.Fprintln(stderr, "usage: MOTTE_URL=... "+stateUsage)
		return 2
	}
	m := &repoMove{clk: clk, out: stdout, path: fs.Arg(0), repo: repos.Text(fs.Arg(0))}
	if err := m.connect(getenv, *key, *kid, *homeURL, *homeKey, *homeKid); err != nil {
		fmt.Fprintln(stderr, "motte repo state:", err)
		return 2
	}
	fine, err := m.state(ctx)
	if err != nil {
		m.say("I cannot tell: %s", printable(err.Error()))
	}
	if !fine {
		return 1
	}
	return 0
}

// printable takes the control characters out of a text that a server can have sent.
func printable(text string) string {
	return strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) {
			return ' '
		}
		return r
	}, text)
}

// state only reads. It says fine when people can work and nothing is left to do.
func (m *repoMove) state(ctx context.Context) (fine bool, err error) {
	near, err := m.side(ctx, m.near, "this server")
	if err != nil {
		return false, err
	}
	other, err := m.side(ctx, m.home, "the other server")
	if err != nil {
		return false, err
	}
	if err := m.sameHome(ctx, near, other); err != nil {
		return false, err
	}
	// This server is read again after the other one was read, so two equal answers of each server mean that there was a moment
	// at which both were true.
	for at, was := range map[moveSide]api.HomeState{m.near: near, m.home: other} {
		if now, err := at.admin.HomeState(ctx, m.path); err != nil {
			return false, err
		} else if !reflect.DeepEqual(now, was) {
			return false, errors.New("the state changes now. Run this command again")
		}
	}
	fine, text := verdict(near, other)
	m.say("%s\nNo server can see that it came back from a backup. After a restore the refs can be old: read \"See the state of a repository\" in docs/operations.md first.", text)
	return fine, nil
}

func (m *repoMove) side(ctx context.Context, at moveSide, name string) (api.HomeState, error) {
	is, err := at.admin.HomeState(ctx, m.path)
	var refused *client.Error
	if errors.As(err, &refused) && (refused.Status == http.StatusNotFound || refused.Status == http.StatusMethodNotAllowed) {
		return is, fmt.Errorf("%s can run an older release, which does not say enough", name)
	}
	if err != nil {
		return is, fmt.Errorf("%s does not say what it has: %w", name, err)
	}
	if is.Move != nil && !plainWord.MatchString(is.Move.Home) || is.Home != "" && !plainWord.MatchString(is.Home) {
		return is, fmt.Errorf("%s names a home that this command does not print", name)
	}
	if is.Server != "" {
		name += fmt.Sprintf(" (%q)", is.Server)
	}
	switch {
	case !is.Known:
		m.say("%s: it does not have %s", name, m.path)
	case is.Home == "":
		m.say("%s: it says that it is the home", name)
	case is.Opening:
		m.say("%s: it says that the home is %s, and that the copy there is not open yet", name, is.Home)
	default:
		m.say("%s: it says that the home is %s", name, is.Home)
	}
	if is.Move != nil {
		m.say("%s: a move to %s started at %s and did not end", name, is.Move.Home, is.Move.StartedAt.UTC().Format(time.RFC3339))
	}
	if is.Replaced {
		m.say("%s: its last open replaced refs and keeps them until its next open: GET /v1/repos/%s/replaced-refs", name, m.path)
	}
	return is, nil
}

// sameHome requires that the other server is the home that this server names, or the one of its first move. Else the two
// answers do not belong together. The grants of this server name its URL, and the home takes only its own.
func (m *repoMove) sameHome(ctx context.Context, near, other api.HomeState) error {
	home := near.Home
	if near.Move != nil && near.Move.Kid == "" {
		home = near.Move.Home
	}
	if home == "" {
		return nil
	}
	if near.PeerURL == "" {
		return fmt.Errorf("this server has no entry for %s in MOTTE_HOMES", home)
	}
	if near.PeerURL != other.Server {
		return fmt.Errorf("this server reaches %s at %q, and the server at --home-url says that its URL is %q. Check --home-url, and MOTTE_AUDIENCE there", home, near.PeerURL, other.Server)
	}
	if near.Home == "" || near.Opening || !other.Known {
		return nil
	}
	at, err := m.near.admin.HomeReturn(ctx, m.path)
	if err != nil {
		return fmt.Errorf("this server cannot read its home %s: %w", home, err)
	}
	if at.Closed != (other.Home != "") {
		return fmt.Errorf("%s says one thing to this server and another one to this command. Run this command again", home)
	}
	return nil
}

// takes says whether the server takes pushes of its own. A server that has a home elsewhere passes them on.
func takes(is api.HomeState) bool { return is.Known && is.Home == "" && !is.Held }

const (
	bothTake  = "Both servers take pushes."
	hereTakes = "This server takes pushes, and the other one does not."
	homeTakes = "The other server takes pushes, and this one has none of its own."
	noneTakes = "No server takes pushes now."
)

func whoTakes(near, other api.HomeState) string {
	switch {
	case takes(near) && takes(other):
		return bothTake
	case takes(near):
		return hereTakes
	case takes(other):
		return homeTakes
	}
	return noneTakes
}

// stateRow is one row of the table of the states in docs/operations.md. who is empty when it is not the same for each pair
// of the row. HOME in do stands for the name of the home.
type stateRow struct {
	here, there, who, do string
	fine                 bool
	is                   func(near, other api.HomeState) bool
}

const (
	noneOrCopy = "no repository, or a closed copy"
	openAgain  = "The copy at HOME did not open, as far as this server knows, so it passes no push on: run `motte repo move --to HOME` again. " + ifRestored
)

// stateRows has a row for each pair of answers, and the first one that fits counts. A row names a command only where that
// command is right for each way into the state, or with the condition under which it is.
var stateRows = []stateRow{
	{here: "no repository", there: "each state", do: "A move from here is not possible. When this server had the repository once: " + keepClosed,
		is: func(near, _ api.HomeState) bool { return !near.Known }},
	{here: "each state, with a hold at one of the two", there: "each state", do: "A move holds writes for at most 60 seconds. Run this command again after that.",
		is: func(near, other api.HomeState) bool { return near.Held || other.Held }},
	{here: "home, with a first move that did not switch", there: "home, without a move", who: bothTake, do: "This can be a first move that was cut: run `motte repo move --to HOME` again. " + ifRestored,
		is: func(near, other api.HomeState) bool {
			return near.Home == "" && takes(other) && other.Move == nil && near.Move != nil && near.Move.Kid == "" && near.Move.Closed == nil
		}},
	{here: "home, in each other case", there: "home", who: bothTake, do: "No command joins them. " + keepClosed,
		is: func(near, other api.HomeState) bool { return near.Home == "" && takes(other) }},
	{here: "home", there: "home elsewhere, and the copy there is not open yet", who: hereTakes, do: "The other server did not finish a move to its home. Run this command from there, with MOTTE_URL of that server. " + ifRestored,
		is: func(near, other api.HomeState) bool { return near.Home == "" && other.Opening }},
	{here: "home, with a move that did not end", there: noneOrCopy, who: hereTakes, fine: true, do: "The move to HOME changed nothing here. " + unlessRestored,
		is: func(near, _ api.HomeState) bool { return near.Home == "" && near.Move != nil }},
	{here: "home", there: noneOrCopy, who: hereTakes, fine: true, do: unlessRestored,
		is: func(near, _ api.HomeState) bool { return near.Home == "" }},
	{here: "home elsewhere", there: "no repository", who: noneTakes, do: "Restore the server HOME from another backup. Without one: " + keepClosed,
		is: func(_, other api.HomeState) bool { return !other.Known }},
	{here: "home elsewhere, and the copy there is not open yet", there: "home", who: homeTakes, do: openAgain,
		is: func(near, other api.HomeState) bool { return near.Opening && takes(other) }},
	{here: "home elsewhere, and the copy there is not open yet", there: "a closed copy", who: noneTakes, do: openAgain,
		is: func(near, _ api.HomeState) bool { return near.Opening }},
	{here: "home elsewhere", there: "home", who: homeTakes, fine: true, do: "This server passes pushes on to HOME. " + unlessRestored,
		is: func(_, other api.HomeState) bool { return takes(other) }},
	{here: "home elsewhere", there: "a closed copy", who: noneTakes, do: "The home HOME is closed: run `motte repo move --back`, which opens this server. It stops when a guarded ref would go back. " + ifRestored,
		is: func(api.HomeState, api.HomeState) bool { return true }},
}

func rowOf(near, other api.HomeState) stateRow {
	return stateRows[slices.IndexFunc(stateRows, func(r stateRow) bool { return r.is(near, other) })]
}

// verdict says first which servers take pushes, from what each one reports, and then what to do.
func verdict(near, other api.HomeState) (fine bool, text string) {
	home := near.Home
	if near.Move != nil {
		home = near.Move.Home
	}
	row := rowOf(near, other)
	return row.fine, whoTakes(near, other) + " " + strings.ReplaceAll(row.do, "HOME", home)
}
