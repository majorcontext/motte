package layerchunk_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/iotest"

	"github.com/klauspost/compress/zstd"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerchunk"
)

func blobsOf(data ...string) (out []layerchunk.Blob) {
	for _, d := range data {
		out = append(out, layerchunk.Blob{SHA: gitpack.Hash(gitpack.Blob, []byte(d)), Size: int64(len(d))})
	}
	return out
}

func write(t *testing.T, data ...string) (chunk []byte, name string) {
	t.Helper()
	var b bytes.Buffer
	blobs := blobsOf(data...)
	if err := layerchunk.Write(&b, blobs, func(i int) ([]byte, error) { return []byte(data[i]), nil }); err != nil {
		t.Fatal(err)
	}
	name, err := layerchunk.Name(blobs)
	if err != nil {
		t.Fatal(err)
	}
	return b.Bytes(), name
}

func read(r io.Reader, name string) (got []string, err error) {
	c, err := layerchunk.Open(r)
	if err != nil {
		return nil, err
	}
	err = c.Each(name, func(_ layerchunk.Blob, d []byte) error {
		got = append(got, string(d))
		return nil
	})
	return got, err
}

func TestAChunkGivesBackItsBlobsInOrder(t *testing.T) {
	t.Parallel()
	data := []string{"", "../lib/index.js", string(bytes.Repeat([]byte("motte "), layerchunk.MaxBlob/6)), "z"}
	for i := range 4000 {
		data = append(data, string(binary.BigEndian.AppendUint32(nil, uint32(i)*2654435761)))
	}
	chunk, name := write(t, data...)
	got, err := read(iotest.HalfReader(bytes.NewReader(chunk)), name)
	if err != nil || len(got) != len(data) {
		t.Fatalf("read %d blobs of %d: %v", len(got), len(data), err)
	}
	for i := range data {
		if got[i] != data[i] {
			t.Fatalf("blob %d differs", i)
		}
	}
}

func TestWriteRefusesABlobThatChanged(t *testing.T) {
	t.Parallel()
	err := layerchunk.Write(io.Discard, blobsOf("before"), func(int) ([]byte, error) { return []byte("after!"), nil })
	if !errors.Is(err, layerchunk.ErrChanged) {
		t.Errorf("write = %v, want ErrChanged", err)
	}
	data := []string{"a", "bc"}
	swapped := blobsOf(data...)
	swapped[0].Size, swapped[1].Size = 2, 1
	err = layerchunk.Write(io.Discard, swapped, func(i int) ([]byte, error) { return []byte(data[i]), nil })
	if !errors.Is(err, layerchunk.ErrChanged) {
		t.Errorf("write with sizes that are right only in sum = %v, want ErrChanged", err)
	}
}

// chunk builds a chunk by hand, so that a test can break one rule of it.
type chunk struct {
	blobs []layerchunk.Blob
	data  string
	count uint32
	plain uint64
	opts  []zstd.EOption
	// noSize leaves the content size out of the frame, and segment makes the content its own window.
	noSize, segment bool
	after           []byte
	// empty is the number of raw blocks of no bytes that follow the frame header, which has 6 bytes here.
	empty int
}

func (c chunk) build(t *testing.T) (raw []byte, tab []byte) {
	t.Helper()
	for _, b := range c.blobs {
		tab = binary.BigEndian.AppendUint32(append(tab, b.SHA[:]...), uint32(b.Size))
	}
	var b bytes.Buffer
	b.WriteString("MLCK")
	_ = binary.Write(&b, binary.BigEndian, uint32(1))
	_ = binary.Write(&b, binary.BigEndian, c.count)
	_ = binary.Write(&b, binary.BigEndian, c.plain)
	z, err := zstd.NewWriter(nil, append([]zstd.EOption{zstd.WithEncoderConcurrency(1)}, c.opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	content := append(bytes.Clone(tab), c.data...)
	switch {
	case c.segment:
		b.Write(z.EncodeAll(content, nil))
	default:
		if z.Reset(&b); !c.noSize {
			z.ResetContentSize(&b, int64(len(content)))
		}
		_, _ = z.Write(content)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	raw = append(b.Bytes(), c.after...)
	if c.empty > 0 {
		raw = slices.Insert(raw, 26, make([]byte, 3*c.empty)...)
	}
	return raw, tab
}

// TestAReaderRefusesAChunkThatBreaksARule: each case is a way to give a reader wrong bytes, more work or more memory
// than the head of the chunk says.
func TestAReaderRefusesAChunkThatBreaksARule(t *testing.T) {
	t.Parallel()
	skippable := []byte{0x50, 0x2a, 0x4d, 0x18, 1, 0, 0, 0, 0}
	good := func() chunk { return chunk{blobs: blobsOf("one", "three"), data: "onethree", count: 2, plain: 56} }
	incompressible := make([]byte, layerchunk.MaxBlob)
	for i, x := 0, uint32(1); i < len(incompressible); i++ {
		x = x*1664525 + 1013904223
		incompressible[i] = byte(x >> 24)
	}
	big := chunk{segment: true, opts: []zstd.EOption{zstd.WithSingleSegment(true)}}
	for i := range 40 {
		incompressible[0] = byte(i)
		big.data += string(incompressible)
		big.blobs = append(big.blobs, blobsOf(string(incompressible))...)
	}
	big.count, big.plain = 40, 40*(24+layerchunk.MaxBlob)
	for what, c := range map[string]struct {
		change func(*chunk)
		ok     bool
	}{
		"nothing":                        {func(*chunk) {}, true},
		"content of another name":        {func(c *chunk) { c.data = "onethre3" }, false},
		"more content":                   {func(c *chunk) { c.data += "!" }, false},
		"less content":                   {func(c *chunk) { c.data = c.data[:7] }, false},
		"a size that hides content":      {func(c *chunk) { c.data += "!"; c.plain++ }, false},
		"a name twice":                   {func(c *chunk) { c.blobs, c.data = blobsOf("one", "one"), "oneone"; c.plain = 54 }, false},
		"a count over the table":         {func(c *chunk) { c.count = 3 }, false},
		"a count of many":                {func(c *chunk) { c.count = 60000 }, false},
		"a count of none":                {func(c *chunk) { c.count = 0 }, false},
		"a frame without its size":       {func(c *chunk) { *c = big; c.segment, c.opts, c.noSize = false, nil, true }, false},
		"a second frame":                 {func(c *chunk) { r, _ := good().build(t); c.after = r[20:] }, false},
		"a skippable frame at the end":   {func(c *chunk) { c.after = skippable }, false},
		"empty blocks without end":       {func(c *chunk) { c.empty = 4 << 10 }, false},
		"a few empty blocks":             {func(c *chunk) { c.empty = 4 }, true},
		"a byte at the end":              {func(c *chunk) { c.after = []byte{0} }, false},
		"a segment of the whole content": {func(c *chunk) { *c = big }, false},
		"the same content in a window":   {func(c *chunk) { *c = big; c.segment, c.opts = false, nil }, true},
		"a dictionary":                   {func(c *chunk) { c.opts = []zstd.EOption{zstd.WithEncoderDictRaw(7, []byte("one three five"))} }, false},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			ch := good()
			c.change(&ch)
			raw, _ := ch.build(t)
			name, err := layerchunk.Name(ch.blobs)
			if err != nil && c.ok {
				t.Fatal(err)
			}
			_, err = read(bytes.NewReader(raw), name)
			if c.ok && err != nil || !c.ok && !errors.Is(err, layerchunk.ErrInvalid) {
				t.Errorf("read = %v, want ok = %v", err, c.ok)
			}
		})
	}
}

// TestAReaderRefusesTheLongestFrameHeader: it is one byte longer than the limit of the decoder package says.
func TestAReaderRefusesTheLongestFrameHeader(t *testing.T) {
	t.Parallel()
	raw, name := write(t, "one", "three")
	raw = append(raw[:24:24], 0xc3)
	raw = append(raw, make([]byte, 64)...)
	if _, err := read(bytes.NewReader(raw), name); !errors.Is(err, layerchunk.ErrInvalid) {
		t.Errorf("read = %v, want ErrInvalid", err)
	}
}

func TestAChunkOfTheFullLengthIsReadAndALongerOneIsNot(t *testing.T) {
	t.Parallel()
	for pad := "a"; ; pad += "a" {
		c := chunk{blobs: blobsOf(pad), data: pad, count: 1, plain: uint64(24 + len(pad))}
		raw, _ := c.build(t)
		// An empty block has 3 bytes, so the content must leave a multiple of 3 to the limit.
		free := 20 + int(c.plain) + 4<<10 - len(raw)
		if free%3 != 0 {
			continue
		}
		name, err := layerchunk.Name(c.blobs)
		if err != nil {
			t.Fatal(err)
		}
		c.empty = free / 3
		raw, _ = c.build(t)
		if _, err := read(bytes.NewReader(raw), name); err != nil {
			t.Errorf("a chunk of the full length: %v", err)
		}
		broken := errors.New("broken line")
		if _, err := read(io.MultiReader(bytes.NewReader(raw), iotest.ErrReader(broken)), name); err != broken {
			t.Errorf("a read error after the full length: %v", err)
		}
		if _, err := read(io.MultiReader(bytes.NewReader(raw), bytes.NewReader([]byte{0})), name); !errors.Is(err, layerchunk.ErrInvalid) {
			t.Errorf("a byte after the full length: %v", err)
		}
		return
	}
}

func TestAReaderRefusesAnotherNameAndEveryCutAndKeepsAReadError(t *testing.T) {
	t.Parallel()
	raw, name := write(t, "one", "three")
	_, other := write(t, "two")
	if _, err := read(bytes.NewReader(raw), other); !errors.Is(err, layerchunk.ErrInvalid) {
		t.Errorf("another name: %v", err)
	}
	for n := range len(raw) + 1 {
		if _, err := read(bytes.NewReader(raw[:n]), name); n < len(raw) && !errors.Is(err, layerchunk.ErrInvalid) {
			t.Errorf("cut at %d: %v", n, err)
		}
		for _, broken := range []error{errors.New("broken line"), io.ErrUnexpectedEOF} {
			fail := func() io.Reader { return io.MultiReader(bytes.NewReader(raw[:n]), iotest.ErrReader(broken)) }
			for how, r := range map[string]io.Reader{"after": fail(), "with": iotest.DataErrReader(fail())} {
				if _, err := read(r, name); err != broken {
					t.Errorf("%v %s byte %d: %v", broken, how, n, err)
				}
			}
		}
	}
}
