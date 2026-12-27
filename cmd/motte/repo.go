package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/devicelogin"
	"go.majorcontext.com/motte/internal/clock"
)

// runCLI runs the command line subcommands and reports ok false for a name that is not one.
func runCLI(ctx context.Context, name string, args []string, getenv func(string) string, stdout, stderr io.Writer) (int, bool) {
	switch name {
	case "repo":
		return runRepo(ctx, args, getenv, stdout, stderr), true
	case "token":
		return runToken(ctx, args, getenv, stdout, stderr), true
	case "key":
		return runKey(ctx, args, getenv, os.Stdin, stdout, stderr), true
	case "audit":
		return runAudit(ctx, args, getenv, stdout, stderr), true
	case "operator-grant":
		return runMint(args, stdout, stderr), true
	case "keygen":
		return runKeygen(args, stdout, stderr), true
	case "login":
		return runLogin(ctx, args, getenv, stdout, stderr), true
	case "native-layers":
		return runNativeLayers(ctx, args, getenv, stdout, stderr), true
	case "layout-plan":
		return runLayoutPlan(ctx, args, getenv, stdout, stderr), true
	}
	return 0, false
}

// credential is MOTTE_TOKEN, or else the token that `motte login` saved. MOTTE_TOKEN is an operator grant, a
// per-user token or an OIDC JWT.
func credential(getenv func(string) string) string {
	if tok := getenv("MOTTE_TOKEN"); tok != "" {
		return tok
	}
	if path, err := devicelogin.DefaultPath("motte"); err == nil {
		if t, err := devicelogin.Load(path, time.Now()); err == nil {
			return t.Value
		}
	}
	return ""
}

// clientOptions is set only by TestMain: a test has no time limit for a call.
var clientOptions []client.Option

func newClient(getenv func(string) string, stderr io.Writer, usage string) (*client.Client, int) {
	tok := credential(getenv)
	if getenv("MOTTE_URL") == "" || tok == "" {
		fmt.Fprintln(stderr, "usage: MOTTE_URL=... MOTTE_TOKEN=... "+usage)
		return nil, 2
	}
	opts, err := httpOptions(getenv, headersFileEnv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return nil, 1
	}
	return client.New(getenv("MOTTE_URL"), client.StaticGrant(tok), append(opts, clientOptions...)...), 0
}

// repoPollEvery is the wait between the calls of `motte repo delete --wait`.
const repoPollEvery = 2 * time.Second

// noRollback is the rule of docs/operations.md, section Repository homes.
const noRollback = `motte repo create: a repository with a home needs every replica on a release that has repository homes.
An older release would act as the home itself and move the refs of the repository here.
After this command no replica may run an older release. Check the replicas, then repeat the command with --no-rollback.`

const (
	guardsUsage = "[--forward PATTERN]... [--fixed PATTERN]..."
	repoUsage   = "motte repo create [--owner OWNER] [--path PATH [--home SERVER --no-rollback " + guardsUsage + "]] NAME"
)

// guardFlags adds the flags of the guards of a home to fs. The function that it returns gives the guards of the flags,
// and the proposal when there is none: a server never picks guards, so the person who runs the command sees them.
func guardFlags(fs *flag.FlagSet) func() api.HomeGuards {
	var forward, fixed list
	fs.Var(&forward, "forward", "guard: a ref, or a prefix with *, that never moves back; repeatable, \"\" for none (default main)")
	fs.Var(&fixed, "fixed", "guard: a ref, or a prefix with *, that never moves; repeatable, \"\" for none (default refs/tags/*)")
	return func() api.HomeGuards {
		if forward == nil && fixed == nil {
			return api.HomeGuards{Forward: []string{"main"}, Fixed: []string{"refs/tags/*"}}
		}
		given := func(l list) []string { return slices.DeleteFunc([]string(l), func(p string) bool { return p == "" }) }
		return api.HomeGuards{Forward: given(forward), Fixed: given(fixed)}
	}
}

func printGuards(w io.Writer, g api.HomeGuards) {
	fmt.Fprintf(w, "guards: forward %q, fixed %q\n", g.Forward, g.Fixed)
}

// runRepo is `motte repo create|guards|accept|move|state|abandon-move|rekey|delete`. It returns the exit code.
func runRepo(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "delete" {
		return runRepoDelete(ctx, args[1:], getenv, stdout, stderr, clock.Real())
	}
	if len(args) > 0 && args[0] == "guards" {
		return runRepoGuards(ctx, args[1:], getenv, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "accept" {
		return runRepoAccept(ctx, args[1:], getenv, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "move" {
		return runRepoMove(ctx, args[1:], getenv, stdout, stderr, clock.Real(), newMoveToken())
	}
	if len(args) > 0 && args[0] == "state" {
		return runRepoState(ctx, args[1:], getenv, stdout, stderr, clock.Real())
	}
	if len(args) > 0 && args[0] == "abandon-move" {
		return runRepoAbandonMove(ctx, args[1:], getenv, stdout, stderr)
	}
	if len(args) > 0 && args[0] == "rekey" {
		return runRepoRekey(ctx, args[1:], getenv, stdout, stderr)
	}
	fs := flag.NewFlagSet("repo create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	owner := fs.String("owner", "operator", "owner of the repository")
	at := fs.String("path", "", "create the repository at this path")
	home := fs.String("home", "", "name of the server that owns the refs, from MOTTE_HOMES of the service")
	accepted := fs.Bool("no-rollback", false, "accept that no replica may run a release without repository homes from now on")
	guards := guardFlags(fs)
	const usage = repoUsage
	if len(args) < 1 || args[0] != "create" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 || *home != "" && *at == "" || *home == "" && (*accepted || flagGiven(fs, "forward") || flagGiven(fs, "fixed")) {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	if *home != "" && !*accepted {
		fmt.Fprintln(stderr, noRollback)
		return 2
	}
	c, code := newClient(getenv, stderr, usage)
	if c == nil {
		return code
	}
	path, err := *at, error(nil)
	if path == "" {
		path, err = c.CreateRepo(ctx, fs.Arg(0), *owner)
	} else {
		req := api.PutRepoRequest{Name: fs.Arg(0), Owner: *owner, Home: *home}
		if *home != "" {
			g := guards()
			req.Guards = &g
		}
		err = c.PutRepo(ctx, path, req)
		if err == nil && *home != "" {
			var made api.Repo
			if made, err = c.Repo(ctx, path); err == nil && made.Guards != nil {
				printGuards(stderr, *made.Guards)
			}
		}
	}
	if err != nil {
		fmt.Fprintln(stderr, "motte repo create:", err)
		return 1
	}
	fmt.Fprintln(stdout, path)
	return 0
}

func flagGiven(fs *flag.FlagSet, name string) (given bool) {
	fs.Visit(func(f *flag.Flag) { given = given || f.Name == name })
	return given
}

// runRepoGuards replaces the guards of a repository with a home elsewhere.
func runRepoGuards(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("repo guards", flag.ContinueOnError)
	fs.SetOutput(stderr)
	guards := guardFlags(fs)
	const usage = "motte repo guards " + guardsUsage + " PATH"
	if fs.Parse(args) != nil || fs.NArg() != 1 {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	c, code := newClient(getenv, stderr, usage)
	if c == nil {
		return code
	}
	g := guards()
	if err := c.SetHomeGuards(ctx, fs.Arg(0), g); err != nil {
		fmt.Fprintln(stderr, "motte repo guards:", err)
		return 1
	}
	printGuards(stdout, g)
	return 0
}

// runRepoAccept accepts a move of a guarded ref that the service refused. The refusal prints the command.
func runRepoAccept(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("repo accept", flag.ContinueOnError)
	fs.SetOutput(stderr)
	from := fs.String("from", "", "the commit that the service accepted last")
	to := fs.String("to", "", "the commit to accept")
	gone := fs.Bool("gone", false, "accept that the ref is no more, in place of --to")
	const usage = "motte repo accept --from COMMIT (--to COMMIT | --gone) -- PATH REF"
	if fs.Parse(args) != nil || fs.NArg() != 2 || *from == "" || *gone != (*to == "") {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	c, code := newClient(getenv, stderr, usage)
	if c == nil {
		return code
	}
	if err := c.AcceptHomeRef(ctx, fs.Arg(0), api.AcceptHomeRef{Ref: fs.Arg(1), From: *from, To: *to, Gone: *gone}); err != nil {
		fmt.Fprintln(stderr, "motte repo accept:", err)
		return 1
	}
	fmt.Fprintf(stdout, "accepted %s at %s\n", fs.Arg(1), cmp.Or(*to, "no commit: it is gone"))
	return 0
}

// runRepoDelete calls the delete route once and prints the state. With --wait it repeats the call every poll until the
// delete has finished. A repeat of the command reports the state with a new grant.
func runRepoDelete(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer, clk clock.Clock) int {
	fs := flag.NewFlagSet("repo delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	wait := fs.Bool("wait", false, "repeat until the delete has finished")
	const usage = "motte repo delete [--wait] REPO"
	if fs.Parse(args) != nil || fs.NArg() != 1 {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	c, code := newClient(getenv, stderr, usage)
	if c == nil {
		return code
	}
	path := fs.Arg(0)
	for {
		done, err := c.DeleteRepo(ctx, path)
		if err != nil {
			fmt.Fprintln(stderr, "motte repo delete:", err)
			if errors.Is(err, client.ErrUnauthorized) && *wait {
				fmt.Fprintln(stderr, "the delete goes on; repeat the command to see its state")
			}
			return 1
		}
		if done {
			fmt.Fprintln(stdout, "deleted "+path)
			return 0
		}
		if !*wait {
			fmt.Fprintln(stdout, "deleting "+path)
			return 0
		}
		if clock.Wait(ctx, clk, repoPollEvery) != nil {
			return 1
		}
	}
}

type list []string

func (l *list) String() string     { return strings.Join(*l, ",") }
func (l *list) Set(v string) error { *l = append(*l, v); return nil }

// runToken is `motte token create|list|revoke`. The service accepts it only with an operator grant.
func runToken(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	const usage = "motte token create --principal P --scope read|write|admin [--repo R]... [--ttl D] | list | revoke ID"
	if len(args) < 1 {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	fs := flag.NewFlagSet("token "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	principal := fs.String("principal", "", "who the token is for, such as an email")
	scope := fs.String("scope", "", "read, write, or admin with no repository")
	ttl := fs.Duration("ttl", 0, "lifetime, at most 24h; 0 for 24h")
	var repos list
	fs.Var(&repos, "repo", "repository text such as native:repo_X (repeatable)")
	if fs.Parse(args[1:]) != nil {
		return 2
	}
	if *ttl < 0 || *ttl > 0 && *ttl < time.Second || *ttl > 24*time.Hour {
		fmt.Fprintln(stderr, "motte token: --ttl must be 0 or from 1s to 24h")
		return 2
	}
	want := map[string]int{"create": 0, "list": 0, "revoke": 1}
	if n, ok := want[args[0]]; !ok || fs.NArg() != n {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	c, code := newClient(getenv, stderr, usage)
	if c == nil {
		return code
	}
	var err error
	switch args[0] {
	case "create":
		var out api.CreateUserTokenResponse
		out, err = c.CreateUserToken(ctx, api.CreateUserTokenRequest{Principal: *principal, Scope: *scope, Repos: repos, TTLSeconds: int64(ttl.Seconds())})
		if err == nil {
			fmt.Fprintf(stdout, "%s\n", out.Token)
			fmt.Fprintf(stderr, "id %s: this is the only time that the token is shown\n", out.UserToken.ID)
		}
	case "list":
		var rows []api.UserToken
		if rows, err = c.UserTokens(ctx); err == nil {
			w := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
			for _, r := range rows {
				state := "active"
				if r.RevokedAt != "" {
					state = "revoked"
				}
				fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", r.ID, r.Principal, r.Scope, strings.Join(r.Repos, ","), r.ExpiresAt, state)
			}
			err = w.Flush()
		}
	case "revoke":
		err = c.RevokeUserToken(ctx, fs.Arg(0))
	}
	if err != nil {
		fmt.Fprintln(stderr, "motte token "+args[0]+":", err)
		return 1
	}
	return 0
}

// runLogin is `motte login [--print]`. Without --print it runs the device flow against MOTTE_OIDC_ISSUER with
// MOTTE_OIDC_CLIENT_ID and saves the token. With --print it prints the saved token.
func runLogin(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("login", flag.ContinueOnError)
	fs.SetOutput(stderr)
	print := fs.Bool("print", false, "print the saved token and exit")
	scope := fs.String("scope", "", "OAuth scope, default \"openid email\"")
	if fs.Parse(args) != nil || fs.NArg() != 0 {
		return 2
	}
	path, err := devicelogin.DefaultPath("motte")
	if err != nil {
		fmt.Fprintln(stderr, "motte login:", err)
		return 1
	}
	if *print {
		t, err := devicelogin.Load(path, time.Now())
		if err != nil {
			fmt.Fprintln(stderr, "motte login:", err)
			return 1
		}
		fmt.Fprintln(stdout, t.Value)
		return 0
	}
	if getenv("MOTTE_OIDC_ISSUER") == "" || getenv("MOTTE_OIDC_CLIENT_ID") == "" {
		fmt.Fprintln(stderr, "usage: MOTTE_OIDC_ISSUER=... MOTTE_OIDC_CLIENT_ID=... motte login [--print] [--scope S]")
		return 2
	}
	tok, err := devicelogin.Login(ctx, devicelogin.Config{Issuer: getenv("MOTTE_OIDC_ISSUER"), ClientID: getenv("MOTTE_OIDC_CLIENT_ID"), Scope: *scope,
		Prompt: func(uri, code, complete string) {
			if complete != "" {
				uri = complete
			}
			fmt.Fprintf(stderr, "Open %s and enter the code %s\n", uri, code)
		}})
	if err == nil {
		err = devicelogin.Save(path, tok)
	}
	if err != nil {
		fmt.Fprintln(stderr, "motte login:", err)
		return 1
	}
	fmt.Fprintln(stderr, "signed in")
	return 0
}
