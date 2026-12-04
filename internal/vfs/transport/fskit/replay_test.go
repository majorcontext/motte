package fskit_test

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/majorcontext/motte/fskitwire"
)

type step struct {
	Name       string          `json:"name"`
	Given      string          `json:"given"`
	Request    json.RawMessage `json:"request"`
	RawHeader  string          `json:"raw_header"`
	Frame      *struct{ Total uint32 }
	Body       string          `json:"body"`
	BodyLen    int             `json:"body_len"`
	Answer     json.RawMessage `json:"answer"`
	AnswerBody string          `json:"answer_body"`
	Closes     bool            `json:"closes"`
}

func fixtures(t *testing.T) map[string][]step {
	t.Helper()
	files, err := filepath.Glob("../../../../testdata/fskit/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	out := map[string][]step{}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var fx struct{ Steps []step }
		if err := json.Unmarshal(raw, &fx); err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		out[strings.TrimSuffix(filepath.Base(f), ".json")] = fx.Steps
	}
	return out
}

// match reports whether got equals want. The string "*" in want matches any value that is present.
func match(got, want any) bool {
	if s, ok := want.(string); ok && s == "*" {
		return got != nil
	}
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok || len(g) != len(w) {
			return false
		}
		for k, wv := range w {
			if gv, present := g[k]; !present || !match(gv, wv) {
				return false
			}
		}
		return true
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return false
		}
		for i := range w {
			if !match(g[i], w[i]) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(got, want)
}

func (s step) bytes(t *testing.T) []byte {
	t.Helper()
	if s.Frame != nil {
		return binary.BigEndian.AppendUint32(nil, s.Frame.Total)
	}
	hdr := []byte(s.RawHeader)
	if s.RawHeader == "" {
		hdr = s.Request
	}
	body := make([]byte, s.BodyLen)
	if s.Body != "" {
		var err error
		if body, err = base64.StdEncoding.DecodeString(s.Body); err != nil {
			t.Fatal(err)
		}
	}
	return rawFrame(hdr, body)
}

func TestWireFixtures(t *testing.T) {
	t.Parallel()
	for name, steps := range fixtures(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := startDaemon(t, nil)
			c := d.dial()
			for _, s := range steps {
				switch s.Given {
				case "disk_full":
					d.disk.mode.Store(int32(diskFull))
				case "flush_fails":
					d.disk.mode.Store(int32(flushFails))
				case "closed":
					if err := d.fs.Detach(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				out := s.bytes(t)
				if _, err := c.Write(out); err != nil {
					t.Fatalf("%s: %v", s.Name, err)
				}
				h, b, err := fskitwire.ReadFrame(c)
				if err != nil {
					t.Fatalf("%s: read answer: %v", s.Name, err)
				}
				var got, want any
				if err := json.Unmarshal(h, &got); err != nil {
					t.Fatalf("%s: answer %q: %v", s.Name, h, err)
				}
				if err := json.Unmarshal(s.Answer, &want); err != nil {
					t.Fatal(err)
				}
				if !match(got, want) {
					t.Errorf("%s: request %s\n got  %s\n want %s", s.Name, s.Request, h, s.Answer)
				}
				if m, _ := got.(map[string]any); m["err"] == "EIO" && !strings.Contains(m["msg"].(string), "store_unavailable") {
					t.Errorf("%s: an EIO message %q lacks the control code", s.Name, m["msg"])
				}
				if wb, _ := base64.StdEncoding.DecodeString(s.AnswerBody); string(wb) != string(b) {
					t.Errorf("%s: answer body %q, want %q", s.Name, b, wb)
				}
				if s.Closes {
					if _, _, err := fskitwire.ReadFrame(c); err != io.EOF {
						t.Errorf("%s: the connection is still open: %v", s.Name, err)
					}
				}
			}
		})
	}
}

func TestFixturesCoverEveryOpAndError(t *testing.T) {
	t.Parallel()
	ops, errs := map[string]bool{}, map[string]bool{}
	for _, steps := range fixtures(t) {
		for _, s := range steps {
			var rq struct{ Op string }
			var an struct{ Err string }
			_ = json.Unmarshal(s.Request, &rq)
			_ = json.Unmarshal(s.Answer, &an)
			ops[rq.Op], errs[an.Err] = true, true
		}
	}
	for _, op := range fskitwire.Ops {
		if !ops[op] {
			t.Errorf("no fixture sends op %s", op)
		}
	}
	for _, code := range fskitwire.Codes {
		if !errs[string(code)] && !slices.Contains([]string{"EACCES", "EPERM", "EROFS"}, string(code)) {
			t.Errorf("no fixture answers %s, which the daemon can return", code)
		}
	}
}
