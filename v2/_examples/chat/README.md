# Chat

```sh
docker compose up --build
```

- <http://localhost:8090>: the chat. Open it in two tabs, each with a nickname of its own.
- <http://localhost:8090/upstream/>: the chat of the Socket.IO repository, unchanged but for one script
  tag, on the default namespace of the same server.
- <http://localhost:16687>: Jaeger, with the traces of the service `go-socket.io-chat`.
- <http://localhost:8090/metrics>: the metrics.

The pages load `socket.io-client` 4.8.4 and jQuery from the internet. `CHAT_PORT` and `JAEGER_PORT` change the
ports:

```sh
CHAT_PORT=18090 JAEGER_PORT=26687 docker compose up --build
```

`docker compose stop chat` ends the server, which closes its connections first, and `docker compose down`
removes the containers and the traces.

**Without Docker.** `go run .` starts the server on `-addr`, `127.0.0.1:8090` by default. It sends traces when
`OTEL_EXPORTER_OTLP_ENDPOINT` has the URL of a collector.

**In the terminal.** Each line is a message, and `/help` lists the commands:

```sh
go run ./cmd/cli -name gopher -room lobby
```

What another user sends cannot control the terminal: each message is one line, and a control character in a
nickname, a text, or the name of a room or an image is printed as U+FFFD, the replacement character.

When the connection is lost, the client connects again and returns to the room that it has shown last. It refuses
what you type meanwhile and does not send it later. It ends with an error when the server refuses or disconnects
it, and when the server does not answer for 30 seconds that it has entered or left a room, although the connection
goes on: it could not tell then in which room it is.

**Limits.** Package [`event`](event/event.go) has the limits of what a client sends and of the rooms. The server
keeps 500 rooms, and a new one takes the place, with the history, of one that nobody is in. A client is in at most
10 rooms at a time. Nothing bounds the connections of one user: a public chat needs accounts, or a limit in front of
the server.

**Load.** 500 clients in rooms of 10 send 10 messages a second each for 30 seconds. The report has the latency
of the acknowledgements, the messages that were lost, and the overflows, the queue and the memory of the
server; `-help` lists the flags that change the load:

```sh
go run ./cmd/load
```

**Tests.** `go test ./...` needs neither Docker nor a network. `make examples` in `v2/` runs them, and the
server with `socket.io-client` 4.
