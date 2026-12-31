package otelsocketio_test

import (
	"context"
	"log/slog"
	"os"

	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

func newServer(tracers *sdktrace.TracerProvider, meters *sdkmetric.MeterProvider) (*socketio.Server, error) {
	engineHooks, socketHooks := otelsocketio.NewHooks(
		otelsocketio.WithTracerProvider(tracers),
		otelsocketio.WithMeterProvider(meters),
		otelsocketio.WithPropagators(propagation.TraceContext{}),
	)
	return socketio.NewServer(socketio.Options{
		Logger: slog.New(otelsocketio.NewSlogHandler(slog.NewJSONHandler(os.Stderr, nil))),
		Hooks:  socketHooks,
		Engine: engineio.Options{Hooks: engineHooks},
	})
}

// The application owns the providers, which export to where it wants, and shuts them down after
// the server.
func ExampleNewHooks() {
	ctx := context.Background()
	tracers, meters := sdktrace.NewTracerProvider(), sdkmetric.NewMeterProvider()
	srv, err := newServer(tracers, meters)
	if err != nil {
		panic(err)
	}
	// Serve srv, an http.Handler, until the application ends.
	if err := srv.Shutdown(ctx); err != nil {
		panic(err)
	}
	if err := tracers.Shutdown(ctx); err != nil {
		panic(err)
	}
	if err := meters.Shutdown(ctx); err != nil {
		panic(err)
	}
	// Output:
}
