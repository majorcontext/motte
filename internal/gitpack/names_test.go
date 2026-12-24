package gitpack

import (
	"bytes"
	"os"
	"testing"
)

func TestTheDetectorSeesThePublishedCollisionsOnThisProcessor(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"shattered.bin", "sha-mbles.bin"} {
		data, err := os.ReadFile("testdata/" + name)
		if err != nil {
			t.Fatal(err)
		}
		for half := range 2 {
			d := NewDetector()
			_, _ = d.Write(data[:half*100])
			_, _ = d.Write(data[half*100:])
			if _, attacked := d.CollisionResistantSum(nil); !attacked {
				t.Errorf("%s is not seen as a collision attack", name)
			}
		}
	}
	for size := range 300 {
		data := bytes.Repeat([]byte{byte(size)}, size)
		if got, err := Names(NewDetector).Of(Blob, data); err != nil || got != Hash(Blob, data) {
			t.Fatalf("the name of %d bytes = %v, %v, want %v", size, got, err, Hash(Blob, data))
		}
	}
}
