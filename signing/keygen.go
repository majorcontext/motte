package signing

import (
	"errors"
	"io"
	"os"
)

// WriteNewKey makes an ML-DSA-65 key, writes its PEM to out and its public key to the file publicPath. It refuses to write a
// private key to a terminal, and it never replaces a file.
func WriteNewKey(out io.Writer, publicPath string) error {
	if f, ok := out.(*os.File); ok {
		if st, err := f.Stat(); err != nil || st.Mode()&os.ModeCharDevice != 0 {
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
	pub, err := os.OpenFile(publicPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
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
