package upperdir

import (
	"context"
	"time"
)

const stableTries = 3

// ScanStable reads the token, then scans and computes the token of the entries that the scan read, and
// retries when the two differ. An unsettled first token ends it after one scan, because the consumer treats
// that token as a change. It returns the first token, so an edit made after the scan read an entry shows in
// the next token. After the last try it returns the last scan with an unsettled token, which no other token
// equals.
func ScanStable(ctx context.Context, fsys FS, root string, base BaseTree, now func() time.Time, skip Skip) ([]Entry, Token, error) {
	es, tok, _, err := ScanStableIf(ctx, fsys, root, base, now, skip, nil)
	return es, tok, err
}

func ScanStableIf(ctx context.Context, fsys FS, root string, base BaseTree, now func() time.Time, skip Skip, same func(Token) bool) ([]Entry, Token, bool, error) {
	w, unchanged, err := scanStable(ctx, fsys, root, base, now, skip, same, false)
	return w.Entries, w.Token, unchanged, err
}

func ScanStableWalk(ctx context.Context, fsys FS, root string, base BaseTree, now func() time.Time, skip Skip, same func(Token) bool) (Walk, bool, error) {
	return scanStable(ctx, fsys, root, base, now, skip, same, true)
}

func scanStable(ctx context.Context, fsys FS, root string, base BaseTree, now func() time.Time, skip Skip, same func(Token) bool, stamps bool) (Walk, bool, error) {
	var last Walk
	var entries int64
	for range stableTries {
		before, err := Fingerprint(fsys, root, now(), skip)
		if err != nil {
			return Walk{}, false, err
		}
		entries = before.Entries
		if same != nil && before.Settled && same(before) {
			return Walk{Token: before}, true, nil
		}
		if last, err = scanWalk(ctx, fsys, root, base, now(), skip, stamps); err != nil {
			return Walk{}, false, err
		}
		if !before.Settled || before.Same(last.Token) {
			last.Token = before
			return last, false, nil
		}
	}
	last.Token = unsettledToken(entries)
	return last, false, nil
}
