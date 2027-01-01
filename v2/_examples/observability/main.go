// Command observability is a chat server on go-socket.io v2 with traces, metrics and logs: it sends
// its spans to an OpenTelemetry collector, serves its metrics at /metrics and writes JSON records
// with the ID of their trace. Each address among the arguments gets a server of its own.
package main

import (
	"context"
	_ "embed"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	otelprometheus "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

//go:embed index.html
var page []byte

type credentials struct {
	Name string `json:"name"`
}

type message struct {
	From string `json:"from,omitempty"` // the server sets it
	Text string `json:"text"`
}

type receipt struct {
	Recipients int `json:"recipients"`
}

var (
	chat   = socketio.NewAckEvent[message, receipt]("message") // from a client
	posted = socketio.NewEvent[message]("message")             // to the others
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Stderr, os.Args[1:]); err != nil {
		panic(err)
	}
}

func run(ctx context.Context, logs io.Writer, addresses []string) error {
	if len(addresses) == 0 {
		addresses = []string{"127.0.0.1:8080"}
	}
	var listeners []net.Listener
	for _, address := range addresses {
		l, err := net.Listen("tcp", address)
		if err != nil {
			return errors.Join(err, closeAll(listeners))
		}
		listeners = append(listeners, l)
	}
	return serve(ctx, logs, listeners)
}

func closeAll(listeners []net.Listener) (err error) {
	for _, l := range listeners {
		err = errors.Join(err, l.Close())
	}
	return err
}

// serve runs a server for each listener until ctx is done or one of them fails. The servers share
// the providers, so the metrics are those of the process; each has a logger of its own.
func serve(ctx context.Context, logs io.Writer, listeners []net.Listener) (err error) {
	defer func() {
		if err != nil {
			_ = closeAll(listeners)
		}
	}()
	// The variables OTEL_EXPORTER_OTLP_... configure the exporter. Without an endpoint in them it
	// sends to the collector of docker-compose.yml.
	var options []otlptracehttp.Option
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		options = append(options, otlptracehttp.WithEndpointURL("http://127.0.0.1:4318"))
	}
	spans, err := otlptracehttp.New(ctx, options...)
	if err != nil {
		return err
	}
	service := resource.NewSchemaless(attribute.String("service.name", "go-socket.io-chat"))
	tracers := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(spans, sdktrace.WithBatchTimeout(time.Second)), sdktrace.WithResource(service))
	registry := prometheus.NewRegistry()
	reader, err := otelprometheus.New(otelprometheus.WithRegisterer(registry), otelprometheus.WithoutScopeInfo())
	if err != nil {
		return err
	}
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithResource(service))

	var sockets []*socketio.Server
	var servers []*http.Server
	var loggers []*slog.Logger
	for _, l := range listeners {
		// Without SOCKETIO_LOG_LEVEL the level is INFO.
		log := slog.New(otelsocketio.NewSlogHandler(slog.NewJSONHandler(logs, &slog.HandlerOptions{ReplaceAttr: logger.ReplaceAttr}))).
			With("server", l.Addr().String())
		io, err := newChat(ctx, log, tracers, meters)
		if err != nil {
			return err
		}
		mux := http.NewServeMux()
		mux.Handle("/socket.io/", io)
		mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
		mux.HandleFunc("/{$}", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write(page)
		})
		sockets = append(sockets, io)
		loggers = append(loggers, log)
		servers = append(servers, &http.Server{
			Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn),
		})
		log.Info("chat: listening", "url", "http://"+l.Addr().String())
	}
	failed := make(chan error, len(servers))
	for i, s := range servers {
		go func() { failed <- s.Serve(listeners[i]) }()
	}
	select {
	case <-ctx.Done():
	case err = <-failed:
	}

	// First Socket.IO, whose websocket connections http.Server does not close, and last the
	// providers, which get the spans and metrics of the end of the sessions.
	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range sockets {
		drainErr := sockets[i].Shutdown(drain)
		if errors.Is(drainErr, context.DeadlineExceeded) {
			// The usual cause is a client over polling that is gone and fetches no message any more. The
			// server is closed all the same.
			loggers[i].Warn("chat: shutdown: messages were discarded", "err", drainErr)
			drainErr = nil
		}
		err = errors.Join(err, drainErr)
	}
	// http.Server waits 5 s for a connection that has sent no request yet.
	end, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range servers {
		err = errors.Join(err, servers[i].Shutdown(end))
	}
	return errors.Join(err, tracers.Shutdown(end), meters.Shutdown(end))
}

// newChat returns a server with the namespace /chat.
func newChat(ctx context.Context, log *slog.Logger, tracers trace.TracerProvider, meters metric.MeterProvider) (*socketio.Server, error) {
	engineHooks, socketHooks := otelsocketio.NewHooks(
		otelsocketio.WithTracerProvider(tracers),
		otelsocketio.WithMeterProvider(meters),
		otelsocketio.WithPropagators(propagation.TraceContext{}),
	)
	io, err := socketio.NewServer(socketio.Options{
		Logger: log, // also of Engine.IO
		Hooks:  socketHooks,
		Engine: engineio.Options{Hooks: engineHooks},
	})
	if err != nil {
		return nil, err
	}
	n, err := io.Namespace(ctx, "/chat")
	if err != nil {
		return nil, err
	}
	tracer := tracers.Tracer("chat")
	return io, errors.Join(
		n.Use(socketio.Auth(func(_ context.Context, s *socketio.Socket, c credentials) error {
			if c.Name == "" {
				return errors.New("a name is required")
			}
			socketio.SetData(s, c.Name)
			return nil
		})),
		chat.Handle(n, func(ctx context.Context, s *socketio.Socket, m message) (receipt, error) {
			if strings.TrimSpace(m.Text) == "" {
				return receipt{}, errors.New("empty message")
			}
			m.From, _ = socketio.Data[string](s)
			// ctx has the span of the event: it is the parent of this one and of the broadcast,
			// and the record has its IDs.
			_, save := tracer.Start(ctx, "chat.save") // a database would be here
			save.End()
			log.InfoContext(ctx, "chat: message", "from", m.From)
			// ctx ends when s leaves, and the others get the message all the same.
			result, err := posted.EmitTo(context.WithoutCancel(ctx), n.To().Except(s.ID()), m)
			return receipt{Recipients: result.LocalRecipients}, err
		}),
	)
}
