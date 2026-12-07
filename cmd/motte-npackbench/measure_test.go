package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestMeasure(t *testing.T) {
	t.Parallel()
	repo, out := os.Getenv("MOTTE_NPACK_MEASURE"), os.Getenv("MOTTE_NPACK_OUT")
	if repo == "" || out == "" {
		t.Skip("set MOTTE_NPACK_MEASURE to a bare repository and MOTTE_NPACK_OUT to a work directory")
	}
	layers, _ := strconv.Atoi(os.Getenv("MOTTE_NPACK_LAYERS"))
	n, _ := strconv.Atoi(os.Getenv("MOTTE_NPACK_N"))
	seed, _ := strconv.ParseUint(os.Getenv("MOTTE_NPACK_SEED"), 10, 64)
	var sizes []int
	for f := range strings.FieldsSeq(os.Getenv("MOTTE_NPACK_WALKS")) {
		v, _ := strconv.Atoi(f)
		sizes = append(sizes, v)
	}
	reps, _ := strconv.Atoi(os.Getenv("MOTTE_NPACK_WALK_REPS"))
	coldN, _ := strconv.Atoi(os.Getenv("MOTTE_NPACK_COLD_N"))
	if coldN == 0 {
		coldN = n
	}
	o := Options{N: max(n, 100), ColdN: max(coldN, 100), WalkSizes: sizes, WalkReps: max(reps, 1), Seed: max(seed, 1), Skip: os.Getenv("MOTTE_NPACK_SKIP"), Maintain: os.Getenv("MOTTE_NPACK_MAINTAIN") != ""}
	bubble := synctest.Test
	if os.Getenv("MOTTE_NPACK_REAL") != "" {
		bubble = func(t *testing.T, f func(*testing.T)) { f(t) }
	}
	if err := Measure(t, filepath.Base(repo), repo, out, max(layers, 1), o, bubble); err != nil {
		t.Fatal(err)
	}
}

func TestLargeFiles(t *testing.T) {
	t.Parallel()
	out, src := os.Getenv("MOTTE_NPACK_LARGE"), os.Getenv("MOTTE_NPACK_GO_REPO")
	if out == "" || src == "" {
		t.Skip("set MOTTE_NPACK_LARGE to an output directory and MOTTE_NPACK_GO_REPO to a bare clone of the Go repository")
	}
	seed, _ := strconv.ParseUint(os.Getenv("MOTTE_NPACK_SEED"), 10, 64)
	rows, err := LargeFiles(t, src, max(seed, 1), 1000, synctest.Test)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(out, "large-s"+strconv.FormatUint(max(seed, 1), 10)+".json"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := writeJSON(f, rows); err != nil {
		t.Fatal(err)
	}
}

func TestLands(t *testing.T) {
	t.Parallel()
	repo, out := os.Getenv("MOTTE_NPACK_LANDS"), os.Getenv("MOTTE_NPACK_OUT")
	if repo == "" || out == "" {
		t.Skip("set MOTTE_NPACK_LANDS to a bare repository and MOTTE_NPACK_OUT to a work directory")
	}
	dir := filepath.Join(out, "lands-"+filepath.Base(repo))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	rep, err := Lands(t.Context(), repo, dir, 1000, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(os.Stdout, rep); err != nil {
		t.Fatal(err)
	}
}

func TestDelayOfARequestIgnoresOtherRequests(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s := NewSimBucket(nil, BucketModel)
		read := func() ([]byte, error) { return make([]byte, 100), nil }
		took := func(keys ...string) time.Duration {
			s.Probe.Reset(7)
			var last time.Duration
			for _, k := range keys {
				t0 := time.Now()
				if _, err := s.do(t.Context(), k, 0, read); err != nil {
					t.Fatal(err)
				}
				last = time.Since(t0)
			}
			return last
		}
		if alone, after := took("a"), took("b", "c", "a"); alone != after {
			t.Errorf("delay of a request: %v alone, %v after other requests", alone, after)
		}
	})
}

func TestBackfill(t *testing.T) {
	t.Parallel()
	repo, out := os.Getenv("MOTTE_NPACK_BACKFILL"), os.Getenv("MOTTE_NPACK_OUT")
	if repo == "" || out == "" {
		t.Skip("set MOTTE_NPACK_BACKFILL to a bare repository with its full history and MOTTE_NPACK_OUT to a work directory")
	}
	layers, _ := strconv.Atoi(os.Getenv("MOTTE_NPACK_LAYERS"))
	name := filepath.Base(repo) + "-" + strings.ReplaceAll(os.Getenv("MOTTE_NPACK_CHUNKS"), " ", "_")
	steps, err := Backfill(t.Context(), repo, filepath.Join(out, name), max(layers, 1), os.Getenv("MOTTE_NPACK_CHUNKS"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(out, name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := writeJSON(f, steps); err != nil {
		t.Fatal(err)
	}
	for _, s := range steps {
		t.Logf("%+v", s)
	}
}
