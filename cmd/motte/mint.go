package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/signing"
)

// runMint is `motte operator-grant --key FILE --kid KID [--scope S] [--repo R] [--ws W --epoch N] [--ttl D]`. It prints a grant
// that the key signs, so an administrator needs no other system to start. The scope is operator, read, import or node.
func runMint(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("operator-grant", flag.ContinueOnError)
	fs.SetOutput(stderr)
	keyFile := fs.String("key", "", "PKCS#8 PEM file of the private key")
	kid := fs.String("kid", "", "key ID that MOTTE_TRUSTED_KEYS lists")
	ttl := fs.Duration("ttl", 0, "lifetime of the grant; default and limit are 60s, and 1h for node")
	scope := fs.String("scope", "operator", "operator, read, import or node")
	repo := fs.String("repo", "", "repository text such as native:repo_X, for read, import and node")
	ws := fs.String("ws", "", "workspace ID, for node")
	epoch := fs.Uint64("epoch", 0, "claim epoch, for node")
	const usage = "usage: motte operator-grant --key FILE --kid KID [--scope operator|read|import|node] [--repo R] [--ws W --epoch N] [--ttl D]"
	if fs.Parse(args) != nil || fs.NArg() != 0 || *keyFile == "" || *kid == "" || *ttl < 0 || !mintable(grant.Scope(*scope)) {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	c := grant.Claims{Scope: grant.Scope(*scope), Repo: *repo, WS: *ws, Epoch: *epoch}
	if c.Scope == grant.ScopeOperator && (c.Repo != "" || c.WS != "" || c.Epoch != 0) || c.Scope != grant.ScopeNode && (c.WS != "" || c.Epoch != 0) {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	if c.Repo != "" {
		if _, err := store.ParseRepo(c.Repo); err != nil {
			fmt.Fprintf(stderr, "motte operator-grant: --repo %q is not a repository text such as native:repo_X\n", c.Repo)
			return 2
		}
	}
	signer, err := loadSigner(*keyFile, *kid)
	if err != nil {
		fmt.Fprintln(stderr, "motte operator-grant:", err)
		return 1
	}
	life := grant.MaxLife(c.Scope)
	if *ttl > life {
		fmt.Fprintf(stderr, "motte operator-grant: --ttl %v is over the limit of %v for scope %s\n", *ttl, life, c.Scope)
		return 2
	}
	if *ttl > 0 {
		life = *ttl
	}
	c.Exp = time.Now().Add(life).Unix()
	tok, err := signer.Mint(c)
	if err != nil {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	fmt.Fprintln(stdout, tok)
	return 0
}

func mintable(s grant.Scope) bool {
	return s == grant.ScopeOperator || s == grant.ScopeRead || s == grant.ScopeImport || s == grant.ScopeNode
}

func loadSigner(keyFile, kid string) (grant.Signer, error) {
	raw, err := os.ReadFile(keyFile)
	if err != nil {
		return grant.Signer{}, err
	}
	priv, err := signing.ParsePrivate(string(raw))
	if err != nil {
		return grant.Signer{}, fmt.Errorf("key file %s: kid %q: %w", keyFile, kid, err)
	}
	return grant.Signer{Kid: kid, Key: priv}, nil
}
