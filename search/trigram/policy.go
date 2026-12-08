package trigram

type Action int

const (
	Publish Action = iota
	Merge
	Rebuild
)

// Check answers what a writer does with the layers that it proposes as the next state: the layers of the state and a
// new delta, or a base and the delta that a merge made. It reads only the size and the names of each layer, so it
// assumes layers that their writer made; a State that it answers Publish for passes the bounds of a reader. A merge
// of the deltas into one delta never answers Merge again.
func (l Limits) Check(next State) Action {
	l = l.or()
	if len(next.Layers) == 0 {
		return Rebuild
	}
	base := next.Layers[0].ID.Size
	deltas := next.Layers[1:]
	var bytes int64
	for _, d := range deltas {
		bytes += d.ID.Size
	}
	if len(deltas) >= 2 && (len(deltas) >= l.MergeAt || 8*bytes >= base) {
		return Merge
	}
	if checkState(next, l.MaxHidden) != nil {
		return Rebuild
	}
	for _, d := range deltas {
		if 2*d.ID.Size > base {
			return Rebuild
		}
	}
	return Publish
}
