package signing_test

import (
	"testing"

	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/signing/signingtest"
)

func TestPrivateSigner(t *testing.T) {
	t.Parallel()
	signingtest.Run(t, func(t *testing.T) signing.Signer {
		k, err := signing.Generate()
		if err != nil {
			t.Fatal(err)
		}
		return k
	})
}
