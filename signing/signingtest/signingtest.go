// Package signingtest holds the conformance suite of signing.Signer.
package signingtest

import (
	"testing"

	"go.majorcontext.com/motte/signing"
)

// Run checks that a signer signs under its context and message only, and keeps one public key.
func Run(t *testing.T, newSigner func(t *testing.T) signing.Signer) {
	t.Helper()
	msg := []byte("payload")
	t.Run("verifies under the same context", func(t *testing.T) {
		t.Parallel()
		s := newSigner(t)
		sig, err := s.Sign("ctx-a", msg)
		if err != nil {
			t.Fatal(err)
		}
		if !s.Public().Verify("ctx-a", msg, sig) {
			t.Error("a signature did not verify under its own context")
		}
	})
	t.Run("fails under another context", func(t *testing.T) {
		t.Parallel()
		s := newSigner(t)
		sig, err := s.Sign("ctx-a", msg)
		if err != nil {
			t.Fatal(err)
		}
		if s.Public().Verify("ctx-b", msg, sig) {
			t.Error("a signature verified under another context")
		}
	})
	t.Run("fails on a changed message", func(t *testing.T) {
		t.Parallel()
		s := newSigner(t)
		sig, err := s.Sign("ctx-a", msg)
		if err != nil {
			t.Fatal(err)
		}
		if s.Public().Verify("ctx-a", []byte("other"), sig) {
			t.Error("a signature verified for another message")
		}
	})
	t.Run("keeps one public key", func(t *testing.T) {
		t.Parallel()
		s := newSigner(t)
		first := s.Public()
		if first.String() == "" || first.String() != s.Public().String() {
			t.Error("Public changed between calls or is empty")
		}
	})
}
