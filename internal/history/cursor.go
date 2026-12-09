package history

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
)

var ErrCursor = errors.New("history: cursor does not decode")

type Form byte

const (
	FormFrom        Form = 'f'
	FormFirstParent Form = 'p'
)

type Cursor struct {
	Repo string
	Form Form
	From *SHA
	To   SHA
	Path []byte
}

const cursorVersion = 1

func (c Cursor) Encode() string {
	b := []byte{cursorVersion, byte(c.Form)}
	b = binary.AppendUvarint(b, uint64(len(c.Repo)))
	b = append(b, c.Repo...)
	if c.From == nil {
		b = append(b, 0)
	} else {
		b = append(b, 1)
		b = append(b, c.From[:]...)
	}
	b = append(b, c.To[:]...)
	b = binary.AppendUvarint(b, uint64(len(c.Path)))
	b = append(b, c.Path...)
	return base64.RawURLEncoding.EncodeToString(b)
}

func DecodeCursor(s string) (Cursor, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) < 2 || b[0] != cursorVersion {
		return Cursor{}, ErrCursor
	}
	c := Cursor{Form: Form(b[1])}
	if c.Form != FormFrom && c.Form != FormFirstParent {
		return Cursor{}, ErrCursor
	}
	b = b[2:]
	take := func() ([]byte, bool) {
		n, w := binary.Uvarint(b)
		if w <= 0 || n > uint64(len(b)-w) {
			return nil, false
		}
		out := b[w : w+int(n)]
		b = b[w+int(n):]
		return out, true
	}
	repo, ok := take()
	if !ok || len(b) < 1 {
		return Cursor{}, ErrCursor
	}
	c.Repo = string(repo)
	has := b[0]
	b = b[1:]
	switch {
	case has == 1 && len(b) >= 20:
		var from SHA
		copy(from[:], b)
		c.From = &from
		b = b[20:]
	case has != 0:
		return Cursor{}, ErrCursor
	}
	if len(b) < 20 {
		return Cursor{}, ErrCursor
	}
	copy(c.To[:], b)
	b = b[20:]
	path, ok := take()
	if !ok || len(b) != 0 || len(path) == 0 {
		return Cursor{}, ErrCursor
	}
	c.Path = path
	return c, nil
}
