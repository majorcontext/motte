package d1_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/meta/d1test"
	"go.majorcontext.com/motte/internal/meta/metatest"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/d1"
)

type pausing struct {
	meta.Store
	pause d1test.Pause
}

func (p pausing) Pause(string) (<-chan struct{}, func()) { return p.pause() }

func TestConformance(t *testing.T) {
	t.Parallel()
	metatest.Run(t, func(t *testing.T) meta.Store {
		url, pause := d1test.StartPausable(t)
		s, err := d1.Open(context.Background(), url, d1test.Token)
		if err != nil {
			t.Fatal(err)
		}
		return pausing{Store: s, pause: pause}
	})
}

func TestOpenIsIdempotentAndRefusesAWrongToken(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url := d1test.Start(t)
	for i := 0; i < 2; i++ {
		if _, err := d1.Open(ctx, url, d1test.Token); err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
	}
	if _, err := d1.Open(ctx, url, "wrong"); err == nil {
		t.Fatal("open with a wrong token succeeded")
	}
}

func TestTheServerKeyMigrationKeepsTheKeys(t *testing.T) {
	t.Parallel()
	url := d1test.Start(t)
	c := d1.NewClient(url, d1test.Token)
	metatest.MigrateKeys(t, func(q string) (out []string, err error) {
		res, err := c.Query(t.Context(), d1.Q(q))
		for text, i := "", 0; i < len(res.Rows) && err == nil; i++ {
			err = res.Rows[i].Scan(&text)
			out = append(out, text)
		}
		return out, err
	}, func() (meta.Store, error) { return d1.Open(t.Context(), url, d1test.Token) })
}

// checkLargeValues covers a manifest of 2.5 MiB, which exceeds the 2,000,000 bytes of a D1 value and which a Worker must
// encode without spreading it into one call, a land log over what one D1 value holds, and the epochs next to 2^53, which
// a double cannot tell apart.
func checkLargeValues(t *testing.T, s meta.Store, url, token string) {
	t.Helper()
	checkLargeManifest(t, s, url, token)
	checkLargeLands(t, s)
	checkLargeEpochs(t, s)
}

const largeManifest = 5 << 19 / 3 * 3

func checkLargeManifest(t *testing.T, s meta.Store, url, token string) {
	t.Helper()
	ctx := context.Background()
	body := bytes.Repeat([]byte{0xAB, 0x00, 0xFF}, largeManifest/3)
	if _, err := s.SwapManifest(ctx, "gh:acme/widgets", 0, body); err != nil {
		t.Fatal(err)
	}
	if m, err := s.Manifest(ctx, "gh:acme/widgets"); err != nil || !bytes.Equal(m.Body, body) {
		t.Fatalf("manifest of %d bytes read back as %d bytes, %v", len(body), len(m.Body), err)
	}
	if _, err := s.SwapManifest(ctx, "gh:acme/widgets", 0, []byte("lost")); !errors.Is(err, meta.ErrManifestStale) {
		t.Fatalf("lost swap = %v, want ErrManifestStale", err)
	}
	if m, err := s.Manifest(ctx, "gh:acme/widgets"); err != nil || !bytes.Equal(m.Body, body) {
		t.Fatalf("manifest after a lost swap has %d bytes, %v", len(m.Body), err)
	}
	rows, err := d1.NewClient(url, token).Query(ctx, d1.Q(`SELECT (SELECT count(*) FROM pack_manifest_chunks WHERE repo = ?1), (SELECT count(*) FROM pack_manifest_heads WHERE repo = ?1)`, "gh:acme/widgets"))
	if err != nil || fmt.Sprint(rows.Rows) != "[[3 1]]" {
		t.Fatalf("stored chunks and heads after a lost swap = %v, %v; want the 3 published chunks and one head", rows.Rows, err)
	}
}

func checkLargeEpochs(t *testing.T, s meta.Store) {
	t.Helper()
	ctx := context.Background()
	const repo = "gh:acme/widgets"
	if _, err := s.Claim(ctx, "ws1", d1.MaxInt, "o1", repo); err != nil {
		t.Fatalf("claim at the largest exact epoch: %v", err)
	}
	sha := strings.Repeat("a", 40)
	for _, epoch := range []uint64{d1.MaxInt + 1, 1 << 63, math.MaxUint64 - 1, math.MaxUint64} {
		_, claim := s.Claim(ctx, "ws1", epoch, "o1", repo)
		_, swap := s.SwapRef(ctx, "ws1", epoch, repo, "main", 0, sha)
		_, heads := s.SwapOpHeads(ctx, "ws1", epoch, repo, 0, []string{"a1"})
		_, layer := s.PutLayer(ctx, "ws1", epoch, repo, meta.Layer{Key: strings.Repeat("c", 64), Tree: sha})
		for i, err := range []error{claim, swap, heads, layer, s.DeleteRef(ctx, "ws1", epoch, repo, "main", 1), s.Report(ctx, "ws1", epoch, repo, 1, "", "a1", "b2"), s.Flush(ctx, "ws1", epoch, 1, "", "a1", "b2")} {
			if err == nil || !strings.Contains(err.Error(), "outside") {
				t.Fatalf("write %d at epoch %d = %v, want a refusal", i, epoch, err)
			}
		}
	}
}

// TestLargeValuesThroughTheFake runs the parts of checkLargeValues in parallel, each on its own fake, because each moves
// MiB through JSON and SQLite under the race detector, and in turn their sum sets the time of the package.
func TestLargeValuesThroughTheFake(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	start := func(t *testing.T) (meta.Store, string) {
		t.Parallel()
		url := d1test.Start(t)
		s, err := d1.Open(ctx, url, d1test.Token)
		if err != nil {
			t.Fatal(err)
		}
		return s, url
	}
	t.Run("manifest", func(t *testing.T) {
		s, url := start(t)
		checkLargeManifest(t, s, url, d1test.Token)
		// The manifest is 2.5 MiB, so a read of it in one response is over this cap and a read by chunk is not.
		small, err := d1.Open(ctx, url, d1test.Token, d1.MaxResponse(2<<20))
		if err != nil {
			t.Fatal(err)
		}
		if m, err := small.Manifest(ctx, "gh:acme/widgets"); err != nil || len(m.Body) != largeManifest {
			t.Fatalf("manifest under a response cap of 2 MiB has %d bytes, %v", len(m.Body), err)
		}
	})
	t.Run("lands", func(t *testing.T) {
		s, url := start(t)
		checkLargeLands(t, s)
		big, err := d1.Open(ctx, url, d1test.Token, d1.MaxResponse(2<<20))
		if err != nil {
			t.Fatal(err)
		}
		rows, err := big.LandLogSince(ctx, "gh:acme/land", "main", strings.Repeat("a", 40), 1000)
		if err != nil || len(rows) != landRows+1 || len(rows[0].Paths) != 1000 || rows[landRows].Paths != nil || rows[landRows-1].Paths != nil {
			t.Fatalf("land log = %d rows, %v; want %d rows, the first with its paths and the last two without", len(rows), err, landRows+1)
		}
	})
	t.Run("epochs and paged reads", func(t *testing.T) {
		s, url := start(t)
		checkLargeEpochs(t, s)
		checkPagedReads(t, url)
	})
}

// checkPagedReads lists under a response cap that no listing fits in one response.
func checkPagedReads(t *testing.T, url string) {
	t.Helper()
	ctx := context.Background()
	full, err := d1.Open(ctx, url, d1test.Token)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		repo := fmt.Sprintf("gh:acme/r%02d", i)
		if err := full.CreateRepo(ctx, meta.Repo{Path: repo, Name: "r", Owner: "o1"}, repo, strings.Repeat("1", 40)); err != nil {
			t.Fatal(err)
		}
		if _, err := full.SwapManifest(ctx, repo, 0, []byte("m")); err != nil {
			t.Fatal(err)
		}
		if _, err := full.EnqueueLand(ctx, meta.LandRequest{ID: fmt.Sprintf("land-%02d", i), Repo: repo, Ref: strings.Repeat("r", 100), Base: strings.Repeat("1", 40), Head: strings.Repeat("2", 40), Kind: meta.WriterMerge}, time.Unix(1000, 0)); err != nil {
			t.Fatal(err)
		}
		if _, err := full.CreateSubscription(ctx, meta.Subscription{ID: fmt.Sprintf("s%02d", i), URL: "https://x.invalid", Secret: "k"}); err != nil {
			t.Fatal(err)
		}
		if err := full.CreateUserToken(ctx, fmt.Sprintf("h%02d", i), meta.UserToken{ID: fmt.Sprintf("t%02d", i), Principal: "p", Scope: "read", Repos: []string{repo}}); err != nil {
			t.Fatal(err)
		}
	}
	small, err := d1.Open(ctx, url, d1test.Token, d1.MaxResponse(2<<10), d1.PageRows(1))
	if err != nil {
		t.Fatal(err)
	}
	repos, err := small.Repos(ctx)
	if err != nil || len(repos) != 10 {
		t.Fatalf("repos = %d, %v", len(repos), err)
	}
	if want, err := full.Repos(ctx); err != nil || fmt.Sprint(want) != fmt.Sprint(repos) {
		t.Fatalf("paged repos differ from the full list: %v", err)
	}
	if refs, err := small.Refs(ctx, "gh:acme/r00"); err != nil || len(refs) != 1 {
		t.Fatalf("refs = %v, %v", refs, err)
	}
	if got, err := small.ManifestRepos(ctx); err != nil || len(got) != 10 {
		t.Fatalf("manifest repos = %d, %v", len(got), err)
	}
	subs, err := small.Subscriptions(ctx)
	if err != nil || len(subs) != 10 || len(subs[0].Cursors) != meta.Partitions {
		t.Fatalf("subscriptions = %d, %v", len(subs), err)
	}
	if want, err := full.Subscriptions(ctx); err != nil || fmt.Sprint(want) != fmt.Sprint(subs) {
		t.Fatalf("paged subscriptions differ from the full list: %v", err)
	}
	if pending, err := small.LandPending(ctx); err != nil || len(pending) != 10 {
		t.Fatalf("pending lands = %d, %v", len(pending), err)
	}
	if toks, err := small.UserTokens(ctx); err != nil || len(toks) != 10 {
		t.Fatalf("user tokens = %d, %v", len(toks), err)
	}
}

const landRows = 60

// checkLargeLands moves a ref with 60 log rows of 1000 paths each, which is 2.7 MiB in one batch, and then with one row
// of 1000 paths of 3000 bytes. That row is over what D1 holds in a value, and over the paths that a log row keeps, so the
// store keeps none, which the contract allows for a change that touched too many paths.
func checkLargeLands(t *testing.T, s meta.Store) {
	t.Helper()
	ctx := context.Background()
	const repo, ref = "gh:acme/land", "main"
	tip := func(i int) string { return fmt.Sprintf("%040x", i+1) }
	tips := []string{strings.Repeat("a", 40)}
	for i := range landRows {
		tips = append(tips, tip(i))
	}
	paths := func(n, size int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("%0*d", size, i)
		}
		return out
	}
	if _, err := s.MergeRef(ctx, repo, ref, 0, tips[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireLandLease(ctx, repo, ref, "o1", time.Unix(1_700_000_000, 0), time.Unix(1_800_000_000, 0)); err != nil {
		t.Fatal(err)
	}
	move := meta.LandMove{Repo: repo, Ref: ref, Old: tips[0], New: tips[landRows], Kind: meta.WriterMerge}
	for i := range landRows {
		move.Rows = append(move.Rows, meta.LandLogRow{Old: tips[i], New: tips[i+1], Paths: paths(1000, 40)})
	}
	now := time.Unix(1_700_000_001, 0)
	if _, err := s.LandRef(ctx, move, "o1", now); err != nil {
		t.Fatalf("land of %d rows with 1000 paths: %v", landRows, err)
	}
	huge := meta.LandMove{Repo: repo, Ref: ref, Old: tips[landRows], New: strings.Repeat("b", 40), Kind: meta.WriterMerge,
		Rows: []meta.LandLogRow{{Old: tips[landRows], New: strings.Repeat("b", 40), Paths: paths(1000, 3000)}}}
	if _, err := s.LandRef(ctx, huge, "o1", now); err != nil {
		t.Fatalf("land with 1000 paths of 3000 bytes: %v", err)
	}
	if rows, err := s.LandLogSince(ctx, repo, ref, tips[landRows], 10); err != nil || len(rows) != 1 || rows[0].Paths != nil {
		t.Fatalf("log of the huge row = %+v, %v; want one row with no paths", rows, err)
	}
	over := meta.LandMove{Repo: repo, Ref: ref, Old: strings.Repeat("b", 40), New: tips[0], Kind: meta.WriterMerge}
	for range 1100 {
		over.Rows = append(over.Rows, meta.LandLogRow{Old: over.Old, New: over.New})
	}
	if _, err := s.LandRef(ctx, over, "o1", now); err == nil || !strings.Contains(err.Error(), "statements") {
		t.Fatalf("land of 1100 rows = %v, want a refusal that names the statements", err)
	}
}

// TestAHoldRefusesARefListThatNoSwitchCanBind covers a move that would copy a repository and then never switch it: D1
// binds at most 2,000,000 bytes in one value.
func TestAHoldRefusesARefListThatNoSwitchCanBind(t *testing.T) {
	t.Parallel()
	url := d1test.Start(t)
	s, err := d1.Open(t.Context(), url, d1test.Token)
	if err != nil {
		t.Fatal(err)
	}
	const repo = "native:many"
	commit := strings.Repeat("a", 40)
	_, move := s.StartMove(t.Context(), repo, "east", "", "")
	if err := s.CreateRepo(t.Context(), meta.Repo{Path: "many", Name: "m", Owner: "o1"}, repo, commit); err != nil || !errors.Is(move, meta.ErrNotFound) {
		t.Fatal(err, move)
	}
	fill := func(from, to int) {
		if _, err := d1.NewClient(url, d1test.Token).Query(t.Context(), d1.Q(`WITH RECURSIVE n(i) AS (SELECT ?1 UNION ALL SELECT i + 1 FROM n WHERE i < ?2)
			INSERT INTO refs (repo, name, commit_sha, generation, updated_at) SELECT ?3, printf('%0200d', i), ?4, 1000 + i, 0 FROM n`, from, to, repo, commit)); err != nil {
			t.Fatal(err)
		}
	}
	fill(1, 3900)
	if _, err := s.StartMove(t.Context(), repo, "east", "", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.HoldMove(t.Context(), repo, "run", time.Hour); err != nil {
		t.Errorf("a hold of 3,901 refs = %v", err)
	}
	fill(3901, 4000)
	if err := s.HoldMove(t.Context(), repo, "run", time.Hour); !errors.Is(err, meta.ErrTooManyRefs) {
		t.Errorf("a hold of 4,001 refs = %v, want ErrTooManyRefs", err)
	}
	if err := s.HoldMove(t.Context(), repo, "run", 0); err != nil {
		t.Errorf("the end of the hold = %v", err)
	}
}
