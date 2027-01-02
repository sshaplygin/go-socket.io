package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otelprometheus "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// Telemetry has the metrics of the process and the traces of the server.
type Telemetry struct {
	// Metrics serves the metrics to Prometheus: those of contrib/otel, of the Go runtime and of the
	// process.
	Metrics http.Handler

	meters  *sdkmetric.MeterProvider
	tracers *sdktrace.TracerProvider // nil without a collector
}

// NewTelemetry returns a Telemetry, which the caller ends with Shutdown after the server. It sends traces
// when a variable OTEL_EXPORTER_OTLP_ENDPOINT or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT names a collector.
func NewTelemetry(ctx context.Context) (*Telemetry, error) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	reader, err := otelprometheus.New(otelprometheus.WithRegisterer(registry), otelprometheus.WithoutScopeInfo())
	if err != nil {
		return nil, err
	}
	service := resource.NewSchemaless(attribute.String("service.name", "go-socket.io-chat"))
	t := &Telemetry{
		Metrics: promhttp.HandlerFor(registry, promhttp.HandlerOpts{}),
		meters:  sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithResource(service)),
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		return t, nil
	}
	spans, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, errors.Join(err, t.meters.Shutdown(ctx))
	}
	t.tracers = sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(spans, sdktrace.WithBatchTimeout(time.Second)), sdktrace.WithResource(service))
	return t, nil
}

// Shutdown sends the spans that wait and ends the providers.
func (t *Telemetry) Shutdown(ctx context.Context) error {
	err := t.meters.Shutdown(ctx)
	if t.tracers != nil {
		err = errors.Join(err, t.tracers.Shutdown(ctx))
	}
	return err
}

func (t *Telemetry) hooks() (*engineio.Hooks, *socketio.Hooks) {
	traces := otelsocketio.WithoutTraces()
	if t.tracers != nil {
		traces = otelsocketio.WithTracerProvider(t.tracers)
	}
	return otelsocketio.NewHooks(traces, otelsocketio.WithMeterProvider(t.meters), otelsocketio.WithPropagators(propagation.TraceContext{}))
}

// NewLogger returns the logger of the program. Its records have the trace_id and the span_id of their
// span, if there is one. Without SOCKETIO_LOG_LEVEL the level is INFO.
func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(otelsocketio.NewSlogHandler(slog.NewTextHandler(w, &slog.HandlerOptions{ReplaceAttr: logger.ReplaceAttr})))
}
