package history

import (
	"bytes"
	"encoding/base64"
	"testing"
)

func TestCursorRoundTripsAndRefusesAnyOtherBytes(t *testing.T) {
	t.Parallel()
	from, to := SHA{1}, SHA{2}
	for _, c := range []Cursor{
		{Repo: "r", Form: FormFrom, From: &from, To: to, Path: []byte("a\xff/b")},
		{Repo: "", Form: FormFirstParent, To: to, Path: []byte{0}},
	} {
		got, err := DecodeCursor(c.Encode())
		if err != nil || got.Repo != c.Repo || got.Form != c.Form || got.To != c.To || !bytes.Equal(got.Path, c.Path) || (got.From == nil) != (c.From == nil) {
			t.Errorf("cursor %+v decoded as %+v, %v", c, got, err)
		}
		raw, _ := base64.RawURLEncoding.DecodeString(c.Encode())
		for _, bad := range [][]byte{raw[:len(raw)-1], append(append([]byte{}, raw...), 0), raw[1:]} {
			if _, err := DecodeCursor(base64.RawURLEncoding.EncodeToString(bad)); err == nil {
				t.Errorf("cursor with %d bytes of %d decoded", len(bad), len(raw))
			}
		}
	}
}
