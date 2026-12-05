// Package observeflowotel sends a Go service's traces and metrics to
// ObserveFlow with the OpenTelemetry SDK.
//
// ObserveFlow receives traces and metrics in OpenTelemetry's protocol, so
// any OpenTelemetry instrumentation works with it (otelhttp, otelgrpc,
// database drivers and so on). Start configures the global tracer and meter
// providers with the same settings the observeflow package uses:
//
//	cfg := observeflow.Configuration{APIKey: key, Endpoint: "https://observeflow.internal:8443", AppVersion: "1.4.0"}
//	observeflow.Configure(cfg)
//	shutdown, err := observeflowotel.Start(ctx, cfg)
//	if err != nil { ... }
//	defer shutdown(context.Background())
//
// Errors reported with observeflow.Error(err, ctx) then link to the span in
// ctx, and show on its trace.
package observeflowotel

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/ObserveFlow/observeflow-go"
)

// Options tune what Start sets up; the zero value is a good default.
type Options struct {
	// MetricInterval is how often metrics are exported; default 30 seconds.
	MetricInterval time.Duration
	// SampleRatio is the share of new traces recorded, from 0 to 1;
	// default (0) records every trace. Traces started elsewhere follow the
	// caller's decision.
	SampleRatio float64
	// NoRuntimeMetrics turns off Go runtime metrics (memory, goroutines)
	// and process CPU time.
	NoRuntimeMetrics bool
}

// Start exports traces and metrics to cfg.Endpoint with cfg.APIKey. Empty
// fields are read from the same OBSERVEFLOW_* environment variables as the
// observeflow package. It sets the global tracer provider, meter provider
// and W3C trace context propagator. Call the returned function at exit to
// flush what is buffered.
func Start(ctx context.Context, cfg observeflow.Configuration, opts ...Options) (shutdown func(context.Context) error, err error) {
	var o Options
	if len(opts) > 0 {
		o = opts[0]
	}
	cfg.APIKey = cmp.Or(cfg.APIKey, os.Getenv("OBSERVEFLOW_API_KEY"))
	cfg.Endpoint = cmp.Or(cfg.Endpoint, os.Getenv("OBSERVEFLOW_ENDPOINT"))
	cfg.Service = cmp.Or(cfg.Service, os.Getenv("OBSERVEFLOW_SERVICE"))
	cfg.Environment = cmp.Or(cfg.Environment, os.Getenv("OBSERVEFLOW_ENVIRONMENT"), "production")
	cfg.AppVersion = cmp.Or(cfg.AppVersion, os.Getenv("OBSERVEFLOW_APP_VERSION"))
	cfg.Hostname = cmp.Or(cfg.Hostname, os.Getenv("OBSERVEFLOW_HOSTNAME"))
	if cfg.APIKey == "" {
		return nil, errors.New("observeflowotel: missing APIKey")
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, fmt.Errorf("observeflowotel: invalid Endpoint %q: use an http:// or https:// URL", cfg.Endpoint)
	}
	headers := map[string]string{"authorization": "Bearer " + cfg.APIKey}

	// The API key decides the service and environment ObserveFlow files
	// data under; these attributes describe the process.
	attrs := []attribute.KeyValue{attribute.String("deployment.environment.name", cfg.Environment)}
	if cfg.Service != "" {
		attrs = append(attrs, attribute.String("service.name", cfg.Service))
	}
	if cfg.AppVersion != "" {
		attrs = append(attrs, attribute.String("service.version", cfg.AppVersion))
	}
	if host := cmp.Or(cfg.Hostname, hostname()); host != "" {
		attrs = append(attrs, attribute.String("host.name", host))
	}
	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(attrs...))
	if err != nil {
		return nil, fmt.Errorf("observeflowotel: resource: %w", err)
	}

	traceOpts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(u.Host), otlptracegrpc.WithHeaders(headers)}
	metricOpts := []otlpmetricgrpc.Option{
		otlpmetricgrpc.WithEndpoint(u.Host), otlpmetricgrpc.WithHeaders(headers),
		// Deltas keep counters correct whichever ObserveFlow instance
		// receives them.
		otlpmetricgrpc.WithTemporalitySelector(deltaTemporality),
	}
	if u.Scheme == "http" {
		traceOpts = append(traceOpts, otlptracegrpc.WithInsecure())
		metricOpts = append(metricOpts, otlpmetricgrpc.WithInsecure())
	}
	traceExp, err := otlptracegrpc.New(ctx, traceOpts...)
	if err != nil {
		return nil, fmt.Errorf("observeflowotel: trace exporter: %w", err)
	}
	metricExp, err := otlpmetricgrpc.New(ctx, metricOpts...)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("observeflowotel: metric exporter: %w", err), traceExp.Shutdown(ctx))
	}

	sampler := sdktrace.AlwaysSample()
	if o.SampleRatio > 0 && o.SampleRatio < 1 {
		sampler = sdktrace.TraceIDRatioBased(o.SampleRatio)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExp), sdktrace.WithResource(res), sdktrace.WithSampler(sdktrace.ParentBased(sampler)),
	)
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExp, sdkmetric.WithInterval(cmp.Or(o.MetricInterval, 30*time.Second)))),
		sdkmetric.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(mp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))

	shutdown = func(ctx context.Context) error {
		return errors.Join(tp.Shutdown(ctx), mp.Shutdown(ctx))
	}
	if !o.NoRuntimeMetrics {
		if err := runtime.Start(runtime.WithMeterProvider(mp)); err != nil {
			return nil, errors.Join(fmt.Errorf("observeflowotel: runtime metrics: %w", err), shutdown(ctx))
		}
		if err := processCPU(mp.Meter("github.com/ObserveFlow/observeflow-go/observeflowotel")); err != nil {
			return nil, errors.Join(fmt.Errorf("observeflowotel: CPU metric: %w", err), shutdown(ctx))
		}
	}
	return shutdown, nil
}

func deltaTemporality(kind sdkmetric.InstrumentKind) metricdata.Temporality {
	switch kind {
	case sdkmetric.InstrumentKindUpDownCounter, sdkmetric.InstrumentKindObservableUpDownCounter:
		return metricdata.CumulativeTemporality // current values, such as memory in use
	default:
		return metricdata.DeltaTemporality
	}
}

// processCPU reports process.cpu.time, the CPU seconds this process used,
// where the platform can tell.
func processCPU(m metric.Meter) error {
	if _, ok := cpuSeconds(); !ok {
		return nil
	}
	_, err := m.Float64ObservableCounter("process.cpu.time", metric.WithUnit("s"),
		metric.WithDescription("CPU time used by this process"),
		metric.WithFloat64Callback(func(_ context.Context, o metric.Float64Observer) error {
			if s, ok := cpuSeconds(); ok {
				o.Observe(s)
			}
			return nil
		}))
	return err
}

func hostname() string {
	h, _ := os.Hostname()
	return strings.TrimSpace(h)
}
