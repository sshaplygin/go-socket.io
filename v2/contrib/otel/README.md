# OpenTelemetry for go-socket.io v2

Traces, metrics and trace IDs in the log records of a go-socket.io v2 server. This is a module of
its own, `github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2`, so that the v2 module does not depend
on OpenTelemetry.

**Status.** In development, without a release. The server calls the hooks of the Engine.IO layer. The
spans and instruments whose names start with `socketio.` stay empty until it calls those of the
Socket.IO layer, and `socketio.ChainHooks` returns no hooks until then.

```go
import (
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
```

- Install the hooks of both layers. The spans of the Socket.IO layer link to the handshake that the
  Engine.IO hooks record.
- The application owns the providers: it creates them before `NewHooks` and shuts them down after
  the server.
- [example_test.go](example_test.go) has the same function with a program around it.
- `engineio.ChainHooks` and `socketio.ChainHooks` add other observers. One to the right of this module
  sees its spans.
- `WithoutTraces` and `WithoutMetrics` turn one part off. `WithEventAllowList` names the events that
  metrics distinguish.

[docs/OBSERVABILITY.md](../../../docs/OBSERVABILITY.md#opentelemetry) lists the spans, the instruments and
their attributes, and says which values a metric replaces with `_unknown`.
