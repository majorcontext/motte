package land

import (
	"bytes"
	"runtime"
	"testing"
	"time"
)

func TestParseCommitCopiesTheContinuationLinesOfAHeaderOnce(t *testing.T) {
	sig := "gpgsig x" + string(bytes.Repeat([]byte("\n y"), 50000))
	data := []byte("tree 1111111111111111111111111111111111111111\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\nx-extra a\n y\n" + sig + "\n\nm\n")
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	c, err := ParseCommit(data)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if n := after.TotalAlloc - before.TotalAlloc; n > 4<<20 {
		t.Errorf("ParseCommit allocated %d bytes for a header of %d bytes", n, len(data))
	}
	if len(c.extra) != 2 || c.extra[0].raw != "x-extra a\n y" || c.extra[1].raw != sig {
		t.Fatalf("extra headers = %d, first %q", len(c.extra), c.extra[0].raw)
	}
	late, err := ParseCommit([]byte("author a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\nx-extra a\ntree 1111111111111111111111111111111111111111\n y\n\nm"))
	if err != nil || len(late.extra) != 1 || late.extra[0].raw != "x-extra a\n y" {
		t.Errorf("a continuation after a late tree gave %+v, %v", late.extra, err)
	}
	out, err := c.Rebuild(c.Tree, c.Tree, time.Unix(1, 0))
	if err != nil || !bytes.Contains(out, []byte("x-extra a\n y\n\nm\n")) {
		t.Errorf("Rebuild = %q, %v", out[:min(len(out), 200)], err)
	}
}
