package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/signing"
)

// runMint is `motte operator-grant --key FILE --kid KID [--ttl D]`. It prints an operator grant that the key signs,
// so an administrator needs no other system to start.
func runMint(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("operator-grant", flag.ContinueOnError)
	fs.SetOutput(stderr)
	keyFile := fs.String("key", "", "PKCS#8 PEM file of the private key")
	kid := fs.String("kid", "", "key ID that MOTTE_TRUSTED_KEYS lists")
	ttl := fs.Duration("ttl", time.Hour, "lifetime of the grant")
	if fs.Parse(args) != nil || fs.NArg() != 0 || *keyFile == "" || *kid == "" || *ttl <= 0 {
		fmt.Fprintln(stderr, "usage: motte operator-grant --key FILE --kid KID [--ttl D]")
		return 2
	}
	tok, err := mintOperator(*keyFile, *kid, *ttl)
	if err != nil {
		fmt.Fprintln(stderr, "motte operator-grant:", err)
		return 1
	}
	fmt.Fprintln(stdout, tok)
	return 0
}

func mintOperator(keyFile, kid string, ttl time.Duration) (string, error) {
	raw, err := os.ReadFile(keyFile)
	if err != nil {
		return "", err
	}
	priv, err := signing.ParsePrivate(string(raw))
	if err != nil {
		return "", fmt.Errorf("key file %s: kid %q: %w", keyFile, kid, err)
	}
	return grant.Signer{Kid: kid, Key: priv}.Mint(grant.Claims{Scope: grant.ScopeOperator, Exp: time.Now().Add(ttl).Unix()})
}
