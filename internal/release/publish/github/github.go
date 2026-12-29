// Package github publishes release artifacts as assets of a GitHub release through the gh CLI.
package github

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"go.majorcontext.com/motte/internal/release/publish"
)

var _ publish.Publisher = Publisher{}

// Publisher attaches files to the release of the tag. Run runs gh with args, and
// Output also returns what it prints; GH_TOKEN and GH_REPO select the account
// and repository.
type Publisher struct {
	Run    func(args ...string) error
	Output func(args ...string) ([]byte, error)
}

func (p Publisher) Publish(tag string, files []string) error {
	if tag == "" {
		return errors.New("github needs a tag")
	}
	// Two jobs may create the release at once; the loser reads the winner.
	if p.Run("release", "view", tag) != nil {
		if err := p.Run("release", "create", tag, "--title", tag, "--notes", ""); err != nil {
			if err := p.Run("release", "view", tag); err != nil {
				return err
			}
		}
	}
	for _, f := range files {
		if err := p.add(tag, f); err != nil {
			return err
		}
	}
	return nil
}

// unfinished is the state of an asset whose upload stopped. It has no bytes that anyone can download.
const unfinished = "starter"

type asset struct{ Name, State, APIURL string }

func (p Publisher) asset(tag, name string) (asset, error) {
	out, err := p.Output("release", "view", tag, "--json", "assets")
	if err != nil {
		return asset{}, err
	}
	var release struct{ Assets []asset }
	if err := json.Unmarshal(out, &release); err != nil {
		return asset{}, err
	}
	for _, a := range release.Assets {
		if a.Name == name {
			return a, nil
		}
	}
	return asset{}, nil
}

// add uploads one file. gh refuses a name that the release has, and then the bytes there decide, or the upload runs
// again when an earlier one did not finish.
func (p Publisher) add(tag, file string) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	refused := p.Run("release", "upload", tag, file)
	if refused == nil {
		return nil
	}
	name := filepath.Base(file)
	there, err := p.asset(tag, name)
	if err != nil {
		return errors.Join(refused, err)
	}
	if there.State == unfinished {
		// The URL names this one asset. A name could mean a newer one, which another publish finished.
		if err := p.Run("api", "--method", "DELETE", there.APIURL); err != nil {
			return errors.Join(refused, err)
		}
		return p.Run("release", "upload", tag, file)
	}
	dir, err := os.MkdirTemp("", "published")
	if err != nil {
		return errors.Join(refused, err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if err := p.Run("release", "download", tag, "--pattern", name, "--dir", dir); err != nil {
		return errors.Join(refused, err)
	}
	old, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return errors.Join(refused, err)
	}
	if !bytes.Equal(old, data) {
		return fmt.Errorf("the release %s already has %s with other bytes", tag, name)
	}
	return nil
}
