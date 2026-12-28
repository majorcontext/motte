package main

import (
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layoutplan"
	"go.majorcontext.com/motte/internal/store"
)

// runLayoutPlan reads the bucket of the server configuration and no meta store: opening one applies its migrations.
func runLayoutPlan(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fail := func(code int, err error) int {
		fmt.Fprintln(stderr, "motte layout-plan:", err)
		return code
	}
	f := flag.NewFlagSet("layout-plan", flag.ContinueOnError)
	// The errors of the flag package repeat the arguments, which can name the repository.
	f.SetOutput(io.Discard)
	repo := f.String("repo", "", "the repository, as `PREFIX:PATH`")
	commit := f.String("commit", "", "the `SHA` of the commit whose files the plan reads")
	manifest := f.String("manifest", "", "a `FILE` with the pack manifest of the repository")
	reads := f.Int64("max-reads", 100_000, "the most reads of the bucket")
	size := f.Int64("max-bytes", 8<<30, "the most bytes read from the bucket")
	limit := f.Duration("timeout", 10*time.Minute, "the most time that the command runs")
	if err := f.Parse(args); err != nil || f.NArg() != 0 {
		fmt.Fprintln(stderr, "usage: motte layout-plan -repo PREFIX:PATH -commit SHA -manifest FILE")
		f.SetOutput(stderr)
		f.PrintDefaults()
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, *limit)
	defer cancel()
	c := layoutplan.Config{MaxReads: *reads, MaxBytes: *size}
	var err error
	if c.Repo, err = store.ParseRepo(*repo); err != nil {
		return fail(2, fmt.Errorf("-repo must be PREFIX:PATH"))
	}
	sha, err := hex.DecodeString(*commit)
	if err != nil || len(sha) != len(c.Commit) {
		return fail(2, fmt.Errorf("-commit must be a full commit SHA"))
	}
	c.Commit = gitpack.SHA(sha)
	if c.Manifest, err = readManifest(*manifest); err != nil {
		return fail(2, fmt.Errorf("-manifest names no file of 1 byte to %d MiB that can be read", maxManifest>>20))
	}
	var conf config
	if err := loadBucket(getenv, &conf); err != nil {
		return fail(2, err)
	}
	if conf.bucketKind == "fs" {
		// Opening a directory without this one creates it.
		if _, err := os.Stat(filepath.Join(conf.bucket, ".tmp")); err != nil {
			return fail(2, fmt.Errorf("the directory holds no bucket"))
		}
	}
	if c.Bucket, err = openBucket(ctx, conf); err != nil {
		return fail(2, fmt.Errorf("the bucket cannot be opened (%T)", err))
	}
	r, err := layoutplan.Run(ctx, c)
	switch {
	case errors.Is(err, layoutplan.ErrReads):
		return fail(1, fmt.Errorf("%w (-max-reads %d)", err, *reads))
	case errors.Is(err, layoutplan.ErrBytes):
		return fail(1, fmt.Errorf("%w (-max-bytes %d)", err, *size))
	case err != nil:
		return fail(1, err)
	}
	if err := r.Write(stdout); err != nil {
		return fail(1, errors.New("the report cannot be written"))
	}
	return 0
}

// maxManifest bounds the manifest file, which the plan holds whole.
const maxManifest = 64 << 20

func readManifest(name string) ([]byte, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	d, err := io.ReadAll(io.LimitReader(f, maxManifest+1))
	if err == nil && (len(d) == 0 || len(d) > maxManifest) {
		err = layoutplan.ErrTooLarge
	}
	return d, err
}
