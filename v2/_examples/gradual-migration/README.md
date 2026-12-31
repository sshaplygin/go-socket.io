# Gradual migration

One program with a server of go-socket.io v1 and one of v2 on the same URL. It is for an application that
cannot update all its clients at once: `socket.io-client` 1.x and 2.x cannot connect to v2, and 3.x and
4.x cannot connect to v1.

```sh
go run .   # -addr :8000
```

- `main.go`: `byProtocol` sends each request to the server of its client, and `serve` ends both servers.
- `legacy/`: the code of v1. It is a package of its own, so that `socketio-migrate`, which rewrites a
  package in place, can run on a copy of it, and so that it can be deleted at the end.
- `current/`: the same for v2.
- `chat/`: the logic that both share. It sends a message through both servers and adds up their counts.

`/status` shows the open connections: `{"online":6,"v1":3,"v2":3}`. A client that is offline is not
counted and can come back, so watch `v1` for some time before you delete `legacy/`.

[docs/MIGRATION.md](../../../docs/MIGRATION.md#gradual-migration) has the steps, and what the two servers do not
share.

`go test -race .` connects `socket.io-client` 2.5.0 and 4.8.4, each on polling, on websocket and with the
upgrade. It needs Node and `make examples-deps` in `v2/`.
