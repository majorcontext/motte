// Package dir publishes release artifacts to a directory of a file system that has hard links.
package dir

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"go.majorcontext.com/motte/internal/release/publish"
)

// Publisher copies files to To, which is the place of one release. It ignores the tag.
type Publisher struct{ To string }

func (p Publisher) Publish(_ string, files []string) error {
	if err := os.MkdirAll(p.To, 0o755); err != nil {
		return err
	}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		if err := add(filepath.Join(p.To, filepath.Base(f)), data); err != nil {
			return err
		}
	}
	return nil
}

// add links a complete file into its place, and a link never replaces one that is there. So a file with a published name
// is whole, also when a publish stops in the middle or two run at once.
func add(path string, data []byte) error {
	whole, err := os.CreateTemp(filepath.Dir(path), ".publish-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(whole.Name()) }()
	_, err = whole.Write(data)
	if err = errors.Join(err, whole.Chmod(0o755), whole.Close()); err != nil {
		return err
	}
	err = os.Link(whole.Name(), path)
	if !errors.Is(err, fs.ErrExist) {
		return err
	}
	old, err := os.ReadFile(path)
	if err == nil && !bytes.Equal(old, data) {
		err = fmt.Errorf("%s is already published with other bytes", path)
	}
	return err
}

var _ publish.Publisher = Publisher{}
