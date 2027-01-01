# Observability example

A chat server on go-socket.io v2 with OpenTelemetry: traces, metrics and trace IDs in the log
records. An OpenTelemetry collector gets the traces and passes them on to Jaeger.

```sh
docker compose up -d
SOCKETIO_LOG_LEVEL=trace go run .
```

Open <http://127.0.0.1:8080> in two tabs and send a message. The page loads `socket.io-client` 4.8.4
from jsDelivr, so it needs network access.

- **Traces.** In Jaeger, <http://localhost:16686>, select the service `go-socket.io-chat`. A message
  is one trace, and its first span links to the `engineio.handshake` span of the tab that sent it:

  ```text
  socketio.event /chat message
  ├── chat.save                       a span of the application
  └── socketio.broadcast /chat message
  ```

- **Metrics.** <http://127.0.0.1:8080/metrics>. `socketio_events_received_total` with
  `event="message"` counts the messages, and the sum of `engineio_sessions` over the transports is the
  number of open tabs. *Disconnect* on the page, or a closed tab, lowers it.
- **Logs.** JSON on stderr. `chat: message`, a record of the application, and `socketio: event` have
  the `trace_id` and the `span_id` of the event. Without `SOCKETIO_LOG_LEVEL` the level is INFO.

`go run . 127.0.0.1:8080 127.0.0.1:8081` runs two servers in one process. Each has a logger of its
own, whose records have the address in `server`; the metrics are those of the process.

The variables `OTEL_EXPORTER_OTLP_...` configure the exporter of the traces, whose default is the
collector on port 4318. At the end the program sends the traces that are left: when it cannot, because
there is no collector, it ends after 10 s with that error. `COLLECTOR_PORT` and `JAEGER_PORT` change the ports that Docker opens:

```sh
COLLECTOR_PORT=14318 JAEGER_PORT=26686 docker compose up -d
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:14318 go run .
```

`docker compose down` removes the containers and the traces. `go test .` needs no container. The
spans, instruments and records are in
[docs/OBSERVABILITY.md](../../../docs/OBSERVABILITY.md#opentelemetry).
