package main

import (
	"flag"
	"fmt"
	"io"

	"github.com/majorcontext/motte/signing"
)

// runKeygen is `motte keygen --public FILE`. It writes a new ML-DSA-65 private key as PKCS#8 PEM to standard output and its
// public key, for MOTTE_TRUSTED_KEYS, to FILE.
func runKeygen(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("keygen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	public := fs.String("public", "", "file that receives the public key")
	if fs.Parse(args) != nil || fs.NArg() != 0 || *public == "" {
		fmt.Fprintln(stderr, "usage: motte keygen --public FILE")
		return 2
	}
	if err := signing.WriteNewKey(stdout, *public); err != nil {
		fmt.Fprintln(stderr, "motte keygen:", err)
		return 1
	}
	return 0
}
