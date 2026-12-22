// Package external signs through a separate executable that holds the key, for example in hardware.
package external

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"time"

	"go.majorcontext.com/motte/signing"
)

const timeout = 2 * time.Minute

// Signer runs Command, then `sign --context C`, which signs the message of its standard input and writes the raw
// signature to its standard output. Command, then `pub`, writes the standard base64 of the raw public key.
type Signer struct {
	Command []string
	// Stderr receives the standard error of Command. Nil discards it. An error of this package never holds it.
	Stderr io.Writer

	mu  sync.Mutex
	pub signing.Public
}

var _ signing.Signer = (*Signer)(nil)

// Sign signs msg through the executable. A signature that does not verify under the key of `pub` is an error.
func (s *Signer) Sign(context string, msg []byte) ([]byte, error) {
	pub, err := s.PublicKey()
	if err != nil {
		return nil, err
	}
	sig, err := s.run(bytes.NewReader(msg), "sign", "--context", context)
	if err != nil {
		return nil, err
	}
	if !pub.Verify(context, msg, sig) {
		return nil, fmt.Errorf("signing: external signer %q returned a signature that does not verify", s.name())
	}
	return sig, nil
}

// PublicKey returns the key that `pub` reports. Only a success is kept, so a failure is tried again on the next call.
func (s *Signer) PublicKey() (signing.Public, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pub.String() != "" {
		return s.pub, nil
	}
	out, err := s.run(nil, "pub")
	if err != nil {
		return signing.Public{}, err
	}
	p, err := signing.ParsePublic(strings.TrimSpace(string(out)))
	if err != nil {
		return signing.Public{}, fmt.Errorf("signing: external signer %q: %w", s.name(), err)
	}
	s.pub = p
	return p, nil
}

// Public returns the key of PublicKey, or the zero value, which verifies nothing, when PublicKey fails.
func (s *Signer) Public() signing.Public {
	p, _ := s.PublicKey()
	return p
}

// name leaves out the arguments, because they can hold a secret.
func (s *Signer) name() string { return s.Command[0] }

func (s *Signer) run(stdin *bytes.Reader, args ...string) ([]byte, error) {
	if len(s.Command) == 0 {
		return nil, errors.New("signing: external signer has no command")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, s.Command[0], append(append([]string(nil), s.Command[1:]...), args...)...)
	// A child of the command can hold its output open after the timeout killed the command.
	cmd.WaitDelay = time.Second
	if stdin != nil {
		cmd.Stdin = stdin
	}
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, s.Stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("signing: external signer %q failed: %w", s.name(), err)
	}
	if out.Len() == 0 {
		return nil, fmt.Errorf("signing: external signer %q wrote no output", s.name())
	}
	return out.Bytes(), nil
}
