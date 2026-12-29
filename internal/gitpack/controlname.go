package gitpack

import (
	"strings"
	"unicode/utf8"
)

// ControlName reports whether a file system can take the entry name for `.git` or `.jj`, the directories of the version
// control tools: the name in any case, with the dots, spaces and stream suffix that NTFS drops, with the code points
// that HFS+ ignores, or as the short name `git~1`. These are the forms of `.git` that `git fsck` refuses; the
// short name of `.jj` is not one.
func ControlName(name string) bool {
	if name == "" {
		return false
	}
	switch name[0] {
	case '.', 'g', 'G', 0xe2, 0xef:
	default:
		if strings.IndexByte(name, '\\') < 0 {
			return false
		}
	}
	if hfsName(name, ".git") || hfsName(name, ".jj") {
		return true
	}
	for {
		if ntfsName(name, ".git") || ntfsName(name, "git~1") || ntfsName(name, ".jj") {
			return true
		}
		i := strings.IndexByte(name, '\\')
		if i < 0 {
			return false
		}
		name = name[i+1:]
	}
}

func ntfsName(name, want string) bool {
	if len(name) < len(want) || !strings.EqualFold(name[:len(want)], want) {
		return false
	}
	rest := strings.TrimLeft(name[len(want):], ". ")
	return rest == "" || strings.IndexByte(`\/:`, rest[0]) >= 0
}

// hfsName ends a name at the first bytes that git reads as no UTF-8, U+FFFE and U+FFFF too.
func hfsName(name, want string) bool {
	n := 0
	for name != "" {
		r, size := utf8.DecodeRuneInString(name)
		if r == utf8.RuneError && size == 1 || r == 0xfffe || r == 0xffff || r == '/' {
			break
		}
		name = name[size:]
		if r >= 0x200c && r <= 0x200f || r >= 0x202a && r <= 0x202e || r >= 0x206a && r <= 0x206f || r == 0xfeff {
			continue
		}
		if 'A' <= r && r <= 'Z' {
			r += 'a' - 'A'
		}
		if n == len(want) || r != rune(want[n]) {
			return false
		}
		n++
	}
	return n == len(want)
}

// RefusedName reports whether a push or a land may not add a tree entry of this name: one that is no name of a file,
// or a control name.
func RefusedName(name string) bool {
	return name == "" || name == "." || name == ".." || strings.IndexByte(name, '/') >= 0 || ControlName(name)
}

// MaxShownPath is the most bytes of a directory that ShowPath gives.
const MaxShownPath = 512

// ShowPath joins the directory dir, empty or with a final slash, and a refused name for a message. A client chooses
// both, so ShowPath keeps only the end of a long directory and the start of a long name.
func ShowPath(dir, name string) string {
	if len(dir) > MaxShownPath {
		dir = "..." + dir[len(dir)-MaxShownPath:]
	}
	if len(name) > MaxShownPath/2 {
		name = name[:MaxShownPath/2] + "..."
	}
	return dir + name
}
