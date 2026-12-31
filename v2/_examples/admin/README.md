# Admin UI example

A server on go-socket.io v2 with the official
[Socket.IO Admin UI](https://github.com/socketio/socket.io-admin-ui) 0.5.1 beside it, unchanged. The UI
is not part of this repository: Docker takes it from npm at the version and checksum of
[package-lock.json](../../contrib/admin/testdata/package-lock.json).

```sh
docker compose up --build
```

1. Open <http://localhost:8080> in two tabs. The page loads `socket.io-client` 4.8.4 from jsDelivr, so it
   needs network access.
2. Open the UI, <http://localhost:8081>. The server URL is `http://localhost:8080`, the username `admin`
   and the password `changeit`.
3. Select the namespace `/` on the page *Sockets*. Both tabs are in the list. Join and leave a room,
   send a message and close a tab: the pages *Sockets*, *Rooms*, *Clients* and *Events* follow.
4. `docker compose restart server`: the UI shows *disconnected*, connects again and has the new state.

The server ignores the commands of the UI, which has no buttons for them. To disconnect sockets and
to move them between rooms from the UI:

```sh
ADMIN_COMMANDS=true docker compose up --build
```

- **The hosted UI.** <https://admin.socket.io> works with the same server URL. The browser can ask for the
  permission that a site on the internet needs to reach this computer.
- **Ports.** `SERVER_PORT=18080 UI_PORT=18081 docker compose up --build`. The server accepts the UI from the
  origins in `-ui-origins`, which Compose sets from `UI_PORT`.
- **Without Docker.** `go run .` starts the server, with `-commands` for the commands. The hosted UI connects
  to it.

The example runs in development mode: an admin sees the handshake, the data and the events of every
client. The password is for a server that only this computer reaches. The options for a real server
are in the [README of contrib/admin](../../contrib/admin/README.md).
