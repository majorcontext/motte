package trigram_test

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/coder/quartz"
	"github.com/majorcontext/motte/mtsx"
	"github.com/majorcontext/motte/search"
	"github.com/majorcontext/motte/search/trigram"
)

type callerFiles map[string][]byte

func (f callerFiles) Get(_ context.Context, key string) ([]byte, error) {
	b, ok := f[key]
	if !ok {
		return nil, errors.New("absent")
	}
	return b, nil
}

func (f callerFiles) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b, err := f.Get(ctx, key)
	if err != nil || off >= int64(len(b)) {
		return nil, err
	}
	if n < 0 || off+n > int64(len(b)) {
		n = int64(len(b)) - off
	}
	return b[off : off+n], nil
}

func (f callerFiles) CreateFrom(_ context.Context, key string, r io.Reader) (bool, error) {
	b, err := io.ReadAll(r)
	if err != nil || f[key] != nil {
		return false, err
	}
	f[key] = b
	return true, nil
}

var _ trigram.Store = callerFiles{}

type callerBlobs map[string][]byte

func (c callerBlobs) Blobs(_ context.Context, ids []string, fn func(int, []byte) error) error {
	for i, id := range ids {
		if err := fn(i, c[id]); err != nil {
			return err
		}
	}
	return nil
}

func TestACallerSearchesALayerWithItsOwnStoreAndBlobs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	texts := []string{"alpha needle one", "beta nothing", "gamma needle two"}
	l := &mtsx.Layer{Postings: map[uint32][]uint32{}}
	blobs := callerBlobs{}
	for i, text := range texts {
		id := sha1.Sum([]byte(text))
		blobs[hex.EncodeToString(id[:])] = []byte(text)
		l.Docs = append(l.Docs, mtsx.Doc{Path: "doc" + string(rune('a'+i)), Blob: id, Size: uint64(len(text))})
		for _, tri := range search.Trigrams([]byte(text)) {
			l.Postings[tri] = append(l.Postings[tri], uint32(i))
		}
	}
	file, err := mtsx.Encode(l)
	if err != nil {
		t.Fatal(err)
	}
	r, err := mtsx.Open(bytes.NewReader(file), int64(len(file)))
	if err != nil {
		t.Fatal(err)
	}
	files := callerFiles{"layer": file}
	st := trigram.State{Generation: 1, Tree: hex.EncodeToString(l.Root[:]), Layers: []trigram.Layer{{Key: "layer", ID: r.Identity()}}}
	q, err := search.Compile(search.Request{Pattern: "needle"})
	if err != nil {
		t.Fatal(err)
	}
	s, err := (&trigram.Index{Store: files}).CandidatesOf(ctx, st, q)
	if err != nil {
		t.Fatal(err)
	}
	res, err := search.Verify(ctx, blobs, quartz.NewReal(), s, q, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Files) != 2 || res.Files[0].Path != "doca" || res.Files[1].Path != "docc" || !res.Complete {
		t.Fatalf("result %+v", res)
	}
}
