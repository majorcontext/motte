package signing

import (
	"errors"
	"io"
	"os"
)

// WriteNewKey makes an ML-DSA-65 key, writes its PEM to out and its public key to publicPath. publicPath is a new file or a
// device such as /dev/fd/3 or /dev/stderr, so the public key reaches a log and the private key a secret store, and no key
// touches a disk. It refuses to write a private key to a terminal, and it never replaces a file.
func WriteNewKey(out io.Writer, publicPath string) error {
	if f, ok := out.(*os.File); ok {
		if st, err := f.Stat(); err != nil || isTerminal(st) {
			return errors.New("standard output is a terminal: pipe the private key to its secret store")
		}
	}
	k, err := Generate()
	if err != nil {
		return err
	}
	pemText, err := k.PEM()
	if err != nil {
		return err
	}
	pub, err := openPublic(publicPath)
	if err != nil {
		return err
	}
	defer pub.Close()
	if _, err := pub.WriteString(k.Public().String() + "\n"); err != nil {
		return err
	}
	_, err = out.Write(pemText)
	return err
}

func openPublic(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if !errors.Is(err, os.ErrExist) {
		return f, err
	}
	f, err = os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err != nil || st.Mode()&(os.ModeDevice|os.ModeNamedPipe|os.ModeSocket) == 0 {
		f.Close()
		return nil, os.ErrExist
	}
	return f, nil
}

func isTerminal(st os.FileInfo) bool {
	null, err := os.Stat(os.DevNull)
	return st.Mode()&os.ModeCharDevice != 0 && (err != nil || !os.SameFile(st, null))
}
