package layerkey

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"unicode/utf8"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	domain     = "motte-layer-v1"
	baseDomain = "motte-layer-base-v1"
)

var ErrInvalid = errors.New("layerkey: invalid inputs")

type Tool struct{ Name, Version string }

type File struct{ Path, SHA string }

// Inputs is everything that decides the content of a layer. The key does not name the repository: the stored row does.
type Inputs struct {
	Platform string
	// Mount is the absolute path where the workspace mounts, because package managers write it into files.
	Mount string
	Roots []string
	Tools []Tool
	// Files must hold at least one file, because a layer with no input proves nothing about its content.
	Files []File
}

// Key returns the 64 hex digits of the key. The order of Roots, Tools and Files does not change it.
func (in Inputs) Key() (string, error) {
	roots := slices.Sorted(slices.Values(in.Roots))
	tools := slices.SortedFunc(slices.Values(in.Tools), func(a, b Tool) int { return strings.Compare(a.Name, b.Name) })
	files := slices.SortedFunc(slices.Values(in.Files), func(a, b File) int { return strings.Compare(a.Path, b.Path) })
	if err := validate(in.Platform, in.Mount, roots, tools, files); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	var b []byte
	str := func(s string) { b = binary.AppendUvarint(append(b, 's'), uint64(len(s))); b = append(b, s...) }
	count := func(n int) { b = binary.AppendUvarint(append(b, 'n'), uint64(n)) }
	str(domain)
	str(in.Platform)
	str(in.Mount)
	count(len(roots))
	for _, r := range roots {
		str(r)
	}
	count(len(tools))
	for _, t := range tools {
		str(t.Name)
		str(t.Version)
	}
	count(len(files))
	for _, f := range files {
		str(f.Path)
		str(f.SHA)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// BaseKey returns the 64 hex digits of the base key: the key without the input files. Two layers share a base key when
// they differ only in their input files. It names a family of layers, never a layer: a layer of the family is a starting
// point and no guarantee about the inputs. Files is ignored.
func (in Inputs) BaseKey() (string, error) {
	roots := slices.Sorted(slices.Values(in.Roots))
	tools := slices.SortedFunc(slices.Values(in.Tools), func(a, b Tool) int { return strings.Compare(a.Name, b.Name) })
	if err := validateBase(in.Platform, in.Mount, roots, tools); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	var b []byte
	str := func(s string) { b = binary.AppendUvarint(append(b, 's'), uint64(len(s))); b = append(b, s...) }
	count := func(n int) { b = binary.AppendUvarint(append(b, 'n'), uint64(n)) }
	str(baseDomain)
	str(in.Platform)
	str(in.Mount)
	count(len(roots))
	for _, r := range roots {
		str(r)
	}
	count(len(tools))
	for _, t := range tools {
		str(t.Name)
		str(t.Version)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

func validate(platform, mount string, roots []string, tools []Tool, files []File) error {
	if err := validateBase(platform, mount, roots, tools); err != nil {
		return err
	}
	return validateFiles(files)
}

func ControlRoot(root string) bool {
	for part := range strings.SplitSeq(root, "/") {
		if gitpack.ControlName(part) {
			return true
		}
	}
	return false
}

func validateBase(platform, mount string, roots []string, tools []Tool) error {
	if platform == "" || !utf8.ValidString(platform) {
		return errors.New("platform is empty or not UTF-8")
	}
	if !path.IsAbs(mount) || path.Clean(mount) != mount || mount == "/" {
		return fmt.Errorf("mount %q is not a clean absolute path below /", mount)
	}
	if len(roots) == 0 {
		return errors.New("no root")
	}
	for i, r := range roots {
		if ControlRoot(r) {
			return fmt.Errorf("root %q contains a control name", r)
		}
		if err := treePath(r); err != nil {
			return err
		}
		for _, up := range roots[:i] {
			if r == up || strings.HasPrefix(r, up+"/") {
				return fmt.Errorf("root %q repeats or nests in %q", r, up)
			}
		}
	}
	for i, t := range tools {
		if t.Name == "" || t.Version == "" || !utf8.ValidString(t.Name+t.Version) {
			return fmt.Errorf("tool %q %q needs a name and a version in UTF-8", t.Name, t.Version)
		}
		if i > 0 && t.Name == tools[i-1].Name {
			return fmt.Errorf("tool %q repeats", t.Name)
		}
	}
	return nil
}

func validateFiles(files []File) error {
	if len(files) == 0 {
		return errors.New("no input file")
	}
	for i, f := range files {
		if err := treePath(f.Path); err != nil {
			return err
		}
		if len(f.SHA) != 40 || strings.Trim(f.SHA, "0123456789abcdef") != "" {
			return fmt.Errorf("file %q has the SHA %q, want 40 lowercase hex digits", f.Path, f.SHA)
		}
		if i > 0 && f.Path == files[i-1].Path {
			return fmt.Errorf("file %q repeats", f.Path)
		}
	}
	return nil
}

func treePath(p string) error {
	if p == "" || !utf8.ValidString(p) || strings.ContainsAny(p, "\x00\\") || path.IsAbs(p) || path.Clean(p) != p || p == "." || p == ".." || strings.HasPrefix(p, "../") {
		return fmt.Errorf("path %q is not a clean relative path inside the tree", p)
	}
	return nil
}
