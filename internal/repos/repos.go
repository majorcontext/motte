// Package repos holds the rules of a repository that the store keeps.
package repos

import (
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/typeid"
)

// Prefix is the repository prefix of a repository that the store keeps.
const Prefix = "native"

// DefaultBranch is the ref that creation points at the root commit.
const DefaultBranch = "main"

const maxNameLen = 100

var ErrInvalidName = errors.New("repos: name must be 1 to 100 bytes with no control character")

// NewPath mints the path of a repository: a TypeID with the prefix repo.
func NewPath() string { return typeid.New("repo") }

// PathOf returns the path of the repository that the idempotency key id creates: repo_ and the base32 text of the
// first 16 bytes of its SHA-256. It keeps this form beside NewPath, because a retry of a create whose first try ran
// on an earlier release must name the same repository.
func PathOf(id string) string {
	sum := sha256.Sum256([]byte(id))
	return "repo_" + base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(sum[:16])
}

// Text returns the repository text of a path.
func Text(path string) string { return Prefix + ":" + path }

// ValidName trims name and applies the name rule: 1 to 100 bytes, no control character.
func ValidName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > maxNameLen || strings.ContainsFunc(name, unicode.IsControl) {
		return "", ErrInvalidName
	}
	return name, nil
}

// RootObjects returns the empty tree and a parentless commit of it, with the
// fixed author motte and at as the time.
func RootObjects(at time.Time) []gitpack.Object {
	tree := gitpack.Hash(gitpack.Tree, nil)
	who := fmt.Sprintf("motte <motte@motte.invalid> %d +0000", at.Unix())
	commit := fmt.Sprintf("tree %s\nauthor %s\ncommitter %s\n\nInitial commit\n", tree, who, who)
	return []gitpack.Object{{Type: gitpack.Tree}, {Type: gitpack.Commit, Data: []byte(commit)}}
}
