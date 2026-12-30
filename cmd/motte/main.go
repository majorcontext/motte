// Command motte is the store service.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/identity/oidc"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/workers"
	"go.majorcontext.com/motte/internal/worldstop"
)

func main() {
	if len(os.Args) > 1 {
		if code, ok := runCLI(context.Background(), os.Args[1], os.Args[2:], os.Getenv, os.Stdout, os.Stderr); ok {
			os.Exit(code)
		}
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log, getenv, worldstop.Limit); err != nil {
		log.Error("motte stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, getenv func(string) string, limit func()) error {
	limit()
	cfg, err := loadConfig(getenv)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.otlp {
		shutdown, err := startTraces(ctx)
		if err != nil {
			return err
		}
		defer shutdown()
	}
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if n := goMemoryLimit(getenv, os.ReadFile); n > 0 {
		debug.SetMemoryLimit(n)
		log.Info("memory limit set", "bytes", n)
	}
	for _, w := range cfg.warnings {
		log.Warn(w)
	}
	cfg.log = log
	db, closeMeta, err := openMeta(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeMeta()
	bucket, err := openBucket(ctx, cfg)
	if err != nil {
		return err
	}
	scfg := server.Config{MetricsApart: cfg.metrics != "", Meta: db, Bucket: bucket, Verifier: verifier(cfg), Logger: log, Events: server.EventsConfig{Retention: cfg.retention, Allow: cfg.eventAllow, AllowHosts: cfg.eventHosts}, Compaction: server.CompactionConfig{Interval: cfg.compactEvery, Grace: cfg.compactGrace, Workers: cfg.maintWorkers, Step: cfg.maintStep}, Lands: server.LandsConfig{RefuseNames: cfg.landNames}, Homes: cfg.homes, Audience: cfg.audience, RangeCacheBytes: rangeCacheBytes(cfg.rangeCacheMiB), WalkRefs: cfg.walkRefs, Search: cfg.search, HistoryPack: cfg.historyPack, NodeKeys: cfg.nodeKeys, History: cfg.history, SmallCommit: cfg.smallCommit, NativeWrites: cfg.native, NativeConvert: cfg.convert, SearchScratch: cfg.searchScratch, SearchScratchBytes: int64(cfg.searchScratchMiB) << 20, Warm: true, Limits: server.Limits{LayerRows: cfg.layerRows, LayerBytes: int64(cfg.layerGiB) << 30, LayerAge: cfg.layerAge}}
	if cfg.oidc != nil {
		if scfg.Identity, err = oidc.New(*cfg.oidc); err != nil {
			return err
		}
		scfg.Rules = cfg.oidcRules
	}
	keys := &devicekey.Verifier{Keys: db, Audience: cfg.audience}
	scfg.DeviceKeys = keys
	srv := server.New(scfg)
	defer srv.Close()
	group := workers.New(context.WithoutCancel(ctx))
	defer drain(group, log)
	if err := group.Go("devicekeys", keys.Run); err != nil {
		return err
	}
	if cfg.pprof != "" {
		if err := group.Go("pprof", func(ctx context.Context) { servePprof(ctx, log, cfg.pprof) }); err != nil {
			return err
		}
	}
	if cfg.metrics != "" {
		ln, err := net.Listen("tcp", cfg.metrics)
		if err != nil {
			return fmt.Errorf("MOTTE_METRICS: %w", err)
		}
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", srv.Metrics())
		if err := group.Go("metrics", func(ctx context.Context) { serveApart(ctx, log, "metrics", ln, mux) }); err != nil {
			return err
		}
	}
	if cfg.otlp {
		shutdown, err := startMetrics(ctx, srv.Registry())
		if err != nil {
			return err
		}
		defer shutdown()
	}
	if err := srv.Start(group, cfg.maintenance); err != nil {
		return err
	}
	hs := httpServer(cfg.listen, srv.Handler())
	errc := make(chan error, 1)
	go func() {
		if cfg.tlsCert != "" {
			errc <- hs.ListenAndServeTLS(cfg.tlsCert, cfg.tlsKey)
			return
		}
		errc <- hs.ListenAndServe()
	}()
	log.Info("motte listening", "addr", cfg.listen)
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := hs.Shutdown(shutdown); err != nil && !errors.Is(err, http.ErrServerClosed) {
		_ = hs.Close()
		return err
	}
	return nil
}

const drainTimeout = 30 * time.Second

func drain(g *workers.Group, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()
	if err := g.Drain(ctx); err != nil {
		log.Error("background workers did not stop", "error", err)
	}
}

func rangeCacheBytes(mib int) int64 { return int64(mib) << 20 }

func verifier(cfg config) *grant.Verifier {
	v := grant.NewVerifier(cfg.keys...)
	if cfg.importBound {
		v.BoundImportLife()
	}
	return v
}

// httpServer closes a connection that carries no request for longer than the 600 seconds for which a load balancer
// commonly keeps a connection to its backend, so that the balancer ends an idle connection and not the server under it.
func httpServer(addr string, h http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 620 * time.Second}
}
