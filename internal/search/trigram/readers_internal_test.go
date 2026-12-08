package trigram

import "testing"

func TestARangeIsKeptAtItsOwnSize(t *testing.T) {
	t.Parallel()
	c := NewReaders(0, 4<<10)
	c.keepRange("k", 0, make([]byte, 8, 64<<10))
	var got []byte
	for k, e := range c.c.ranges.items {
		if k.key == "k" {
			got = e.Value.(*lruEntry[rangeKey, []byte]).val
		}
	}
	if len(got) != 8 || cap(got) != len(got) || c.c.ranges.used > c.c.ranges.max {
		t.Errorf("kept range: len %d cap %d, cache %d of %d", len(got), cap(got), c.c.ranges.used, c.c.ranges.max)
	}
}

func TestARangeThatTheCacheRefusesIsNotCopied(t *testing.T) {
	c := NewReaders(0, 4<<10)
	big, small := make([]byte, 8<<10), make([]byte, 64)
	c.keepRange("k", 0, small)
	for name, b := range map[string][]byte{"oversized": big, "cached": small} {
		if n := testing.AllocsPerRun(10, func() { c.keepRange("k", 0, b) }); n != 0 {
			t.Errorf("%s range: %v allocations, want none", name, n)
		}
	}
}
