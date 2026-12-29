package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/fs"
	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/server"
	mstore "go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/workers"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
)

type slowBucket struct {
	bucket.Store
	d time.Duration
}

func (s slowBucket) Unwrap() bucket.Store { return s.Store }

func (s slowBucket) wait(ctx context.Context) error {
	t := time.NewTimer(s.d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s slowBucket) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.Store.Get(ctx, key)
}

func (s slowBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.Store.GetRange(ctx, key, off, n)
}

func (s slowBucket) Version(ctx context.Context, key string) (string, error) {
	if err := s.wait(ctx); err != nil {
		return "", err
	}
	return s.Store.Version(ctx, key)
}

// slowMeta adds -db-latency to each read and swap of a manifest, to stand in for a database that is a network hop away.
type slowMeta struct {
	meta.Store
	d time.Duration
}

func (s slowMeta) At(p meta.Place) meta.Store {
	s.Store = s.Store.At(p)
	return s
}

func (s slowMeta) Manifest(ctx context.Context, repo string) (meta.Manifest, error) {
	if err := (slowBucket{d: s.d}).wait(ctx); err != nil {
		return meta.Manifest{}, err
	}
	return s.Store.Manifest(ctx, repo)
}

func (s slowMeta) SwapManifest(ctx context.Context, repo string, expect int64, body []byte) (int64, error) {
	if err := (slowBucket{d: s.d}).wait(ctx); err != nil {
		return 0, err
	}
	return s.Store.SwapManifest(ctx, repo, expect, body)
}

func runServe(ctx context.Context, args []string) error {
	fs2 := flag.NewFlagSet("serve", flag.ContinueOnError)
	listen := fs2.String("listen", "127.0.0.1:8080", "listen address")
	keyFile := fs2.String("key", "motte.key", "PKCS#8 PEM key")
	kid := fs2.String("kid", "local", "key ID")
	db := fs2.String("sqlite", "motte.db", "SQLite database file")
	pg := fs2.String("postgres", "", "PostgreSQL DSN; it replaces -sqlite")
	dir := fs2.String("bucket", "objects", "directory of the filesystem bucket")
	latency := fs2.Duration("latency", 0, "wait added to each read of the bucket")
	dbLatency := fs2.Duration("db-latency", 0, "wait added to each read and swap of a manifest, as a database across a network adds")
	compaction := fs2.Bool("compaction", true, "run maintenance of packs and layers")
	if err := fs2.Parse(args); err != nil {
		return err
	}
	priv, err := loadSigner(*keyFile, *kid)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	var ms meta.Store
	if *pg != "" {
		p, err := postgres.Open(ctx, *pg, log)
		if err != nil {
			return err
		}
		defer p.Close()
		ms = p
	} else {
		sq, err := sqlite.Open(ctx, *db)
		if err != nil {
			return err
		}
		defer sq.Close()
		ms = sq
	}
	root, err := fs.New(*dir)
	if err != nil {
		return err
	}
	var store bucket.Store = root.Bucket("motte")
	if *latency > 0 {
		store = slowBucket{store, *latency}
	}
	if *dbLatency > 0 {
		ms = slowMeta{ms, *dbLatency}
	}
	pub := priv.Key.Public()
	scopes := []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeWrite, grant.ScopeImport, grant.ScopeOperator, grant.ScopeMerge}
	srv := server.New(server.Config{Meta: ms, Bucket: store, Verifier: grant.NewVerifier(grant.Key{Kid: *kid, Public: pub, Scopes: scopes}), Logger: log, Warm: true, RangeCacheBytes: mstore.DefaultRangeCacheBytes})
	group := workers.New(ctx)
	if err := srv.Start(group, *compaction); err != nil {
		return err
	}
	defer func() {
		_ = group.Drain(context.WithoutCancel(ctx))
		srv.Close()
	}()
	hs := &http.Server{Addr: *listen, Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = hs.Close()
	}()
	fmt.Fprintln(os.Stderr, "motte-loadtest: serving on", *listen)
	if err := hs.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}
	return nil
}
