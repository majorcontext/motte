package gitpack

import (
	"fmt"

	"github.com/pjbgf/sha1cd"
)

// Detector is a SHA-1 that also reports the mark of a collision attack in the bytes that it hashed. Of bytes with the
// mark it gives another sum than SHA-1.
type Detector = sha1cd.CollisionResistantHash

// NewDetector returns the Detector of this service.
func NewDetector() Detector { return sha1cd.New().(Detector) }

// CollisionError refuses an object whose bytes carry the mark of a SHA-1 collision attack. Name is the SHA-1 name.
type CollisionError struct{ Name SHA }

func (e *CollisionError) Error() string {
	return fmt.Sprintf("the object %s carries the mark of a SHA-1 collision attack", e.Name)
}

// Names gives an object its name when the bytes come from outside. Hash names the bytes that the service stored or made.
type Names func() Detector

// Of returns the name of an object, or a *CollisionError.
func (n Names) Of(t Type, data []byte) (SHA, error) {
	d := n.Start(t, int64(len(data)))
	_, _ = d.Write(data)
	var s SHA
	sum, attacked := d.CollisionResistantSum(s[:0])
	if attacked {
		return SHA{}, &CollisionError{Name: Hash(t, data)}
	}
	return SHA(sum), nil
}

// Start returns a Detector that holds the header of an object of size bytes.
func (n Names) Start(t Type, size int64) Detector {
	d := n()
	_, _ = fmt.Fprintf(d, "%s %d\x00", t, size)
	return d
}
