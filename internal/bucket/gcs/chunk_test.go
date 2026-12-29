package gcs

import "testing"

func TestTheWriterOfASmallObjectTakesNoMoreThanTheObjectNeeds(t *testing.T) {
	t.Parallel()
	const step, most = 256 << 10, 16 << 20
	for n, want := range map[int]int{0: step, 1: step, step - 1: step, step: 2 * step, 3 << 20: 3<<20 + step, most - 1: most, most: most, 64 << 20: most} {
		if got := chunkFor(n); got != want {
			t.Errorf("the chunk of an object of %d bytes is %d, want %d", n, got, want)
		}
	}
}
