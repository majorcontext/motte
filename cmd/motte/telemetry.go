package main

import (
	"context"
	"crypto/rand"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"sync"
	"time"

	promclient "github.com/prometheus/client_golang/prometheus"
	promebridge "go.opentelemetry.io/contrib/bridges/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const flushTimeout = 5 * time.Second

const instanceIDKey = attribute.Key("service.instance.id")

// processResource is the resource of the traces and the metrics of this process. Without a service.instance.id the
// replicas of a deployment export one series, and a backend that turns cumulative points into deltas mixes their
// totals and drops histogram points.
var processResource = sync.OnceValue(func() *resource.Resource { return withInstance(resource.Default(), rand.Text()) })

// withInstance returns base with the service.instance.id id, or base when OTEL_RESOURCE_ATTRIBUTES already set one.
func withInstance(base *resource.Resource, id string) *resource.Resource {
	if _, ok := base.Set().Value(instanceIDKey); ok {
		return base
	}
	return resource.NewWithAttributes(base.SchemaURL(), append(base.Attributes(), instanceIDKey.String(id))...)
}

// startTraces exports spans over OTLP to the endpoint of OTEL_EXPORTER_OTLP_ENDPOINT. The SDK reads the sampler, the
// service name and the headers from the standard OTEL_* variables. The returned function flushes and stops it.
func startTraces(ctx context.Context) (func(), error) {
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(processResource()))
	otel.SetTracerProvider(tp)
	return func() { flush(tp.Shutdown) }, nil
}

// startMetrics exports the metrics of reg over OTLP, on the interval of OTEL_METRIC_EXPORT_INTERVAL, so /metrics and
// the exporter report the same metrics.
func startMetrics(ctx context.Context, reg promclient.Gatherer) (func(), error) {
	exp, err := otlpmetrichttp.New(ctx)
	if err != nil {
		return nil, err
	}
	reader := sdkmetric.NewPeriodicReader(exp, sdkmetric.WithProducer(metricProducer(reg)))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithResource(processResource()))
	otel.SetMeterProvider(mp)
	return func() { flush(mp.Shutdown) }, nil
}

// metricProducer sends each monotonic counter as delta points, because the backend sums the points of a counter. The
// temporality selector of the reader cannot do it: the bridge marks its points cumulative, and the reader passes the
// points of a producer through unchanged.
func metricProducer(reg promclient.Gatherer) sdkmetric.Producer {
	return &deltaSums{inner: promebridge.NewMetricProducer(promebridge.WithGatherer(reg)), last: map[sumKey]sumPoint{}}
}

type sumKey struct {
	scope, name string
	attrs       attribute.Distinct
}

type sumPoint struct {
	value       float64
	start, time time.Time
}

type deltaSums struct {
	inner sdkmetric.Producer
	mu    sync.Mutex
	last  map[sumKey]sumPoint
}

func (d *deltaSums) Produce(ctx context.Context) ([]metricdata.ScopeMetrics, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	sms, err := d.inner.Produce(ctx)
	for i := range sms {
		for j, m := range sms[i].Metrics {
			s, ok := m.Data.(metricdata.Sum[float64])
			if !ok || !s.IsMonotonic || s.Temporality != metricdata.CumulativeTemporality {
				continue
			}
			for k, dp := range s.DataPoints {
				key := sumKey{sms[i].Scope.Name, m.Name, dp.Attributes.Equivalent()}
				prev, seen := d.last[key]
				d.last[key] = sumPoint{dp.Value, dp.StartTime, dp.Time}
				if seen && dp.StartTime.Equal(prev.start) && dp.Value >= prev.value {
					s.DataPoints[k].Value -= prev.value
					s.DataPoints[k].StartTime = prev.time
				}
			}
			s.Temporality = metricdata.DeltaTemporality
			sms[i].Metrics[j].Data = s
		}
	}
	return sms, err
}

func flush(shutdown func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	_ = shutdown(ctx)
}

// servePprof serves the profiles on addr, a listener of its own: the public handler never carries them.
// It also turns on the mutex and block profiles.
func servePprof(ctx context.Context, log *slog.Logger, addr string) {
	runtime.SetMutexProfileFraction(100)
	runtime.SetBlockProfileRate(1000000)
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Error("listener stopped", "serves", "profiles", "error", err)
		return
	}
	serveApart(ctx, log, "profiles", ln, mux)
}

// serveApart serves h on ln, a listener of its own, until ctx ends.
func serveApart(ctx context.Context, log *slog.Logger, what string, ln net.Listener, h http.Handler) {
	log.Info("motte "+what+" listening", "addr", ln.Addr().String())
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		if err != http.ErrServerClosed {
			log.Error("listener stopped", "serves", what, "error", err)
		}
	case <-ctx.Done():
		_ = srv.Close()
		<-errc
	}
}
