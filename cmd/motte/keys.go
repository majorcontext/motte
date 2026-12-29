package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/signing"
)

// headersFileEnv names a file of "Name: value" lines that every call of the command line adds to its requests, in the
// format of MOTTE_VFS_HEADERS_FILE.
const headersFileEnv = "MOTTE_HEADERS_FILE"

// homeHeadersFileEnv is headersFileEnv for the home of `motte repo move`. The headers can hold a credential of one
// server, so the other one never gets them.
const homeHeadersFileEnv = "MOTTE_HOME_HEADERS_FILE"

// httpOptions returns the client option that adds the headers of the file that the variable env names, or none when it
// is unset.
func httpOptions(getenv func(string) string, env string) ([]client.Option, error) {
	path := getenv(env)
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", env, err)
	}
	defer f.Close()
	h, err := store.ParseHeaders(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", env, err)
	}
	return []client.Option{client.WithHTTPClient(&http.Client{Transport: store.HeaderTransport(http.DefaultTransport, h)})}, nil
}

// readPublicKey reads the base64 public key that `motte keygen --public` writes, from the file or from stdin for "-".
func readPublicKey(path string, stdin io.Reader) (string, error) {
	var raw []byte
	var err error
	if path == "-" {
		raw, err = io.ReadAll(io.LimitReader(stdin, 1<<16))
	} else {
		raw, err = os.ReadFile(path)
	}
	if err != nil {
		return "", err
	}
	text := strings.TrimSpace(string(raw))
	if _, err := signing.ParsePublic(text); err != nil {
		return "", fmt.Errorf("%s is not the base64 of an ML-DSA-65 public key", path)
	}
	return text, nil
}

// runKey is `motte key add|list|repos|revoke`. The service accepts it only with an operator grant.
func runKey(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout, stderr io.Writer) int {
	const usage = "motte key add --principal P --public-key FILE|- --class enclave|file|server --scope S... --repo R... | list | repos --repo R... KID | revoke KID"
	if len(args) < 1 {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	fs := flag.NewFlagSet("key "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	principal := fs.String("principal", "", "the person, such as an email, or the name of the other server")
	pubFile := fs.String("public-key", "", "file of the base64 public key, or - for standard input")
	class := fs.String("class", "", "enclave, file or server")
	var scopes, repos list
	fs.Var(&scopes, "scope", "read or write (repeatable)")
	fs.Var(&repos, "repo", "repository text such as native:repo_X (repeatable)")
	if fs.Parse(args[1:]) != nil {
		return 2
	}
	want := map[string]int{"add": 0, "list": 0, "repos": 1, "revoke": 1}
	if n, ok := want[args[0]]; !ok || fs.NArg() != n || args[0] == "add" && (*principal == "" || *pubFile == "" || *class == "" || len(scopes) == 0) || args[0] == "repos" && len(repos) == 0 {
		fmt.Fprintln(stderr, "usage: "+usage)
		return 2
	}
	c, code := newClient(getenv, stderr, usage)
	if c == nil {
		return code
	}
	var err error
	switch args[0] {
	case "add":
		var pub string
		if pub, err = readPublicKey(*pubFile, stdin); err != nil {
			break
		}
		var out api.CreateKeyResponse
		if out, err = c.CreateKey(ctx, api.CreateKeyRequest{Principal: *principal, PublicKey: pub, Class: *class, Scopes: scopes, Repos: repos}); err == nil {
			fmt.Fprintln(stdout, out.Kid)
		}
	case "list":
		var rows []api.Key
		if rows, err = c.Keys(ctx); err == nil {
			w := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
			for _, r := range rows {
				state := "active"
				end, endErr := time.Parse(time.RFC3339, r.ExpiresAt)
				switch {
				case r.RevokedAt != "":
					state = "revoked " + r.RevokedAt
				case endErr == nil && !time.Now().Before(end):
					state = "ended " + r.ExpiresAt
				case endErr == nil:
					state = "active until " + r.ExpiresAt
				}
				fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", r.Kid, r.Principal, r.Class, strings.Join(r.Scopes, ","), strings.Join(r.Repos, ","), state)
			}
			err = w.Flush()
		}
	case "repos":
		err = c.SetKeyRepos(ctx, fs.Arg(0), repos)
	case "revoke":
		err = c.RevokeKey(ctx, fs.Arg(0))
	}
	if err != nil {
		fmt.Fprintln(stderr, "motte key "+args[0]+":", err)
		return 1
	}
	return 0
}

// runAudit is `motte audit [--principal P] [--kid K] [--repo R] [--since T]`. It prints every matching entry, newest first.
func runAudit(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	const usage = "motte audit [--principal P] [--kid KID] [--repo R] [--since RFC3339|DURATION]"
	fs := flag.NewFlagSet("audit", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var f api.AuditFilter
	fs.StringVar(&f.Principal, "principal", "", "only entries of this person")
	fs.StringVar(&f.Kid, "kid", "", "only entries of this device or agent key")
	fs.StringVar(&f.Repo, "repo", "", "only entries of this repository text")
	fs.StringVar(&f.Since, "since", "", "only entries from this time: RFC 3339, or a duration such as 24h before now")
	if fs.Parse(args) != nil || fs.NArg() != 0 {
		return 2
	}
	if d, err := time.ParseDuration(f.Since); err == nil && f.Since != "" {
		f.Since = time.Now().Add(-d).UTC().Format(time.RFC3339)
	}
	c, code := newClient(getenv, stderr, usage)
	if c == nil {
		return code
	}
	w := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
	cursor := ""
	for {
		rows, next, err := c.Audit(ctx, f, cursor, 1000)
		if err != nil {
			fmt.Fprintln(stderr, "motte audit:", err)
			return 1
		}
		for _, r := range rows {
			fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", r.At, r.Route, r.Repo, r.Ref, r.Result, r.Principal, r.Device, r.Agent, r.Label, r.RequestID)
		}
		if next == "" {
			break
		}
		cursor = next
	}
	if err := w.Flush(); err != nil {
		fmt.Fprintln(stderr, "motte audit:", err)
		return 1
	}
	return 0
}
