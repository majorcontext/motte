package nodeid

import (
	"fmt"
	"sync"
)

// Key is the position of a directory: the entry Index of the directory with slot Parent.
type Key struct {
	Parent uint64
	Index  uint32
}

// Record is one allocation: the directory at Key has slot Slot.
type Record struct {
	Slot uint64
	Key
}

// Log receives the allocations of a Table. One Append is one batch: either all of its records are kept or none.
type Log interface {
	Append(recs []Record) error
}

// Table gives each directory of a tree a slot. A slot never changes and is never reused. The table holds no names and
// no tree.
type Table struct {
	mu    sync.RWMutex
	byKey map[Key]uint64
	keys  []Key
	log   Log
}

// NewTable returns a table that writes its allocations to log. A nil log keeps them in memory only.
func NewTable(log Log) *Table {
	return &Table{byKey: map[Key]uint64{}, log: log}
}

// SetLog attaches log to a table that was rebuilt by Replay, so that its next allocation is appended.
func (t *Table) SetLog(log Log) {
	t.mu.Lock()
	t.log = log
	t.mu.Unlock()
}

// Slot returns the slot of the directory at entry idx of the directory with slot parent and allocates it on first
// sight. The slot is visible to others only after the log has taken its record.
func (t *Table) Slot(parent uint64, idx uint32) (uint64, error) {
	k := Key{parent, idx}
	t.mu.RLock()
	s, ok := t.byKey[k]
	t.mu.RUnlock()
	if ok {
		return s, nil
	}
	var one [1]uint64
	if err := t.Slots([]Key{k}, one[:]); err != nil {
		return 0, err
	}
	return one[0], nil
}

// Slots is Slot for several directories, with one log append for all that are new. It fills out, which has one
// element for each key.
func (t *Table) Slots(keys []Key, out []uint64) error {
	missing := false
	t.mu.RLock()
	for i, k := range keys {
		s, ok := t.byKey[k]
		out[i] = s
		missing = missing || !ok
	}
	t.mu.RUnlock()
	if !missing {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	next := uint64(len(t.keys)) + 2
	var fresh []Record
	pending := map[Key]uint64{}
	for i, k := range keys {
		if s, ok := t.byKey[k]; ok {
			out[i] = s
			continue
		}
		if s, ok := pending[k]; ok {
			out[i] = s
			continue
		}
		if err := t.checkLocked(k, next); err != nil {
			return err
		}
		pending[k] = next
		out[i] = next
		fresh = append(fresh, Record{Slot: next, Key: k})
		next++
	}
	if t.log != nil {
		if err := t.log.Append(fresh); err != nil {
			return err
		}
	}
	for _, r := range fresh {
		t.byKey[r.Key] = r.Slot
		t.keys = append(t.keys, r.Key)
	}
	return nil
}

func (t *Table) checkLocked(k Key, slot uint64) error {
	if k.Index > MaxIndex {
		return fmt.Errorf("%w: entry index %d", ErrInvalid, k.Index)
	}
	if slot > MaxSlot {
		return fmt.Errorf("%w: out of directory slots", ErrInvalid)
	}
	if k.Parent != RootSlot && (k.Parent < 2 || k.Parent >= slot) {
		return fmt.Errorf("%w: parent slot %d is unknown", ErrInvalid, k.Parent)
	}
	return nil
}

// Lookup returns the position of the directory with slot s.
func (t *Table) Lookup(s uint64) (Key, bool) {
	if s < 2 {
		return Key{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if s-2 >= uint64(len(t.keys)) {
		return Key{}, false
	}
	return t.keys[s-2], true
}

// Len is the number of directories that have a slot, not counting the root.
func (t *Table) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.keys)
}
