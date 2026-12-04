//go:build !unix

package upperstore

import (
	"errors"
	"io"
)

func lockFile(string) (io.Closer, error) {
	return nil, errors.New("upper store lock needs a unix host")
}
