# Socket.IO Admin UI

This document owns the contract between the v2 server and the official
[Socket.IO Admin UI](https://github.com/socketio/socket.io-admin-ui): the wire events, the
supported features, authentication, redaction, buffering, synchronization and the Go
declarations of roadmap stage 5L-B. It covers one server with the memory adapter; the
cluster contract is added by stage 5C ([ROADMAP.md](ROADMAP.md), Stage 5).

**Status:** implemented by the stages B1 to B5 of [ROADMAP.md](ROADMAP.md), without a release. The
[root package](#root-package-additions) has the observation, the snapshot and the commands, the module
[contrib/admin](#module-contribadmin) the rest; its [README](../v2/contrib/admin/README.md) has the
installation and the options. The module is compared with the
[recorded packets](#comparison-with-the-fixtures) of the reference and tested with the pinned UI in a
browser ([Verification](#verification)). [_examples/admin](../v2/_examples/admin/README.md) is a server with
the UI beside it.

## Pinned upstream

| Component | Version |
| --- | --- |
| UI and instrumentation | [`@socket.io/admin-ui@0.5.1`](https://www.npmjs.com/package/@socket.io/admin-ui/v/0.5.1), tag `0.5.1`, commit `232d87af04777b108725bd70c248b5e929a5057d` |
| UI build | `ui/dist` of that package (`js/app.0d7d7845.js`), the build https://admin.socket.io serves |
| Client inside the UI | `socket.io-client` 4.5.0, `socket.io-msgpack-parser` 3.0.1 |
| Reference server of the fixtures | `socket.io` 4.8.4 with `socket.io-client` 4.8.4 |

[`v2/contrib/admin/testdata`](../v2/contrib/admin/testdata/README.md) holds the packets an
admin client exchanges with that instrumentation, and the program that records them. Where
a fixture and this document differ, this document applies;
[Comparison with the fixtures](#comparison-with-the-fixtures) lists every such place.

## Wire contract

The admin client is an ordinary Socket.IO client of the admin namespace (default `/admin`).
All events are positional. A *time* is a string in the form of JavaScript's
`Date.prototype.toJSON`: UTC with milliseconds, `2026-01-01T00:00:01.000Z`. A *timestamp* is
a number, Unix milliseconds.

### Server to UI

| Event | Arguments | Mode | Effect in the UI |
| --- | --- | --- | --- |
| `session` | `sessionId` string | both | stored in the browser and sent as `auth.sessionId` after a page load |
| `config` | `{supportedFeatures: string[]}` | both | selects pages and buttons |
| `server_stats` | `ServerStats` | both | server list, dashboard; a server without one for 10 s is shown as unhealthy, stays in the list and in every total |
| `all_sockets` | `Socket[]` | development | **replaces** every socket, room and client, at any time; selects the namespace the pages show, which no other event does; an open page of one socket keeps the object it was opened with |
| `socket_connected` | `Socket`, time | development | adds the socket; ignored for a known ID, except in the event list |
| `socket_updated` | `{id, nsp, data}` or `{id, nsp, transport}` | development | deep-merged into a known socket: a removed object key stays visible, and arrays merge by index, so `["x","y"]` followed by `["z"]` shows `["z","y"]` |
| `socket_disconnected` | `nsp`, `id`, `reason` strings, time | development | removes the socket; `reason` is only shown |
| `room_joined` | `nsp`, `room`, `id` strings, time | development | adds the socket to the room **without a duplicate check** |
| `room_left` | `nsp`, `room`, `id` strings, time | development | removes the socket from the room and an empty room |
| `event_received` | `nsp`, `id` strings, `args` array, time | development | event list |
| `event_sent` | `nsp`, `id` strings, `args` array, time | development | event list |

`args` starts with the event name; an acknowledgement callback is not listed. Binary values
are attachments of the admin event with the standard placeholders, numbered from 0, so the
admin event is a BINARY_EVENT. An outgoing event is reported once per recipient.

`Socket`:

| Field | Type | Value |
| --- | --- | --- |
| `id`, `nsp` | string | socket ID and namespace |
| `clientId` | string | opaque key of the Engine.IO session; equal for the sockets of one session |
| `transport` | string | `polling` or `websocket`, the current one |
| `data` | any JSON | `RemoteSocket.Data`, `{}` when there is none; for the receiving admin's own socket see [Large servers](#large-servers) |
| `handshake` | object | `address`, `headers`, `query`, `issued` (timestamp), `secure`, `time`, `url`, `xdomain` of `RemoteSocket.Handshake` (ROADMAP 2.3, *Accessors*), never `auth` |
| `rooms` | string[] | includes the room of the socket ID; the order has no meaning |

`handshake.address` is the header `cf-connecting-ip`, else `x-forwarded-for`, else the peer
address. A client can forge both headers: the value is for display. `transport` is read when
the record is queued; for a session that is already gone it is `polling`, and the
`socket_disconnected` of its sockets follows.

`ServerStats`:

| Field | Type | Value |
| --- | --- | --- |
| `serverId` | string | key of the server in the UI, see [Server ID](#server-id) |
| `hostname`, `pid` | string, number | of the process |
| `uptime` | number | seconds, fractional |
| `clientsCount`, `pollingClientsCount` | number | open Engine.IO sessions, and those on polling |
| `namespaces` | `{name: string, socketsCount: number}[]` | every registered namespace, sorted by name |
| `aggregatedEvents` | `{timestamp, type, subType?, count}[]` | counts since the previous `server_stats`, one entry per second, type and subtype |

The aggregated types are `rawConnection`, `rawDisconnection` (with the Engine.IO close reason
as `subType`), `packetsIn`, `packetsOut`, `bytesIn` and `bytesOut`. Packets and bytes count
Engine.IO MESSAGE packets with a non-empty payload; bytes exclude the packet type and base64.
`subType` is absent for the other types.

`reason` of `socket_disconnected` is the disconnect reason of ROADMAP 2.3 (*Disconnect
reasons*), and the `subType` of `rawDisconnection` is the Engine.IO close reason of the
session. A client that closes its websocket connection, or whose connection is lost, gives
`transport close` in both, as in the fixtures; [V2_PROTOCOL.md](V2_PROTOCOL.md), *End of a
websocket connection*, has the rule for every such end. `connect timeout` does not occur, because it ends
sockets whose CONNECT was not acknowledged, and these are not reported.

Counting starts when the module admits the first admin client and stops when the last one
leaves. A client is admitted when every middleware of the admin namespace has accepted it. The session and the CONNECT of the first admin client are therefore not counted; its
CONNECT answer and everything after it are, and so are later admin clients.

### Order

- After the CONNECT packet: `session` when the client logged in with credentials, `config`,
  in development mode `all_sockets`, and the first `server_stats`, whose `aggregatedEvents`
  is empty. Nothing precedes the CONNECT packet: the client in the pinned UI drops events
  that arrive before its `connect` handler has registered the listeners.
- `all_sockets` is never empty: it always contains the socket of the admin client that
  receives it. The UI selects its namespace only from this event, and with an empty list the
  Sockets page stays empty.
- `server_stats` every two seconds while an admin client is connected, counted from the
  admission of the first one. All clients get the same counts.
- A later `all_sockets` on the same connection
  ([Buffering and overflow](#buffering-and-overflow)) is followed by a `server_stats` whose
  `aggregatedEvents` is empty again. The UI adds up every count it receives, so the counts
  come only with the timer.
- A connecting socket: `room_joined` for each room it is in, then `socket_connected`, whose
  `rooms` lists them. The UI ignores the rooms of a socket it does not know.
- An ending socket: `socket_disconnected`, then `room_left` for each of its rooms, in any
  order.
- The events about one socket are in the order of its changes. Between sockets there is no
  order, also not between two sockets of one session.

### UI to server

| Event | Arguments | Go operation |
| --- | --- | --- |
| `join` | `nsp`, `room`, `filter?` | `SocketsJoin` |
| `leave` | `nsp`, `room`, `filter?` | `SocketsLeave` |
| `_disconnect` | `nsp`, `close` boolean, `filter?` | `DisconnectSockets` |
| `emit` | `nsp`, `filter` or `null`, event name, `...args` with attachments | `BroadcastOperator.SendPacket` |

`filter` is one room name; the UI passes a socket ID to select one socket. An absent, `null`
or empty filter selects the namespace. `close` false ends the namespace socket, true closes
its Engine.IO session. The pinned UI sends `join`, `leave` and `_disconnect`, never `emit`,
and requests no acknowledgement; the result of a command is visible through live updates.

- *Read-only.* With `AllowCommands` false the handler ignores every command before it decodes
  the arguments; `config` alone would be no protection.
- *Arguments.* A command with a missing argument or one of the wrong type, with an empty room
  or an empty event name is ignored, and so is an event of any other name. Additional
  arguments of `join`, `leave` and `_disconnect` are ignored. An acknowledgement, when
  requested, is not sent.
- *Namespace.* `nsp` selects a registered namespace, and one without the leading slash gets it, as
  in Node; a command creates none, because the application declares its namespaces or the rules for
  them. A dynamic namespace (ROADMAP 2.3F) that a command has selected is permanent from then on,
  because the module gets it with `Server.Namespace`. `join`, `leave` and `_disconnect` work on the admin
  namespace too. `emit` does not: the module alone sends the events of its namespace.
- *Time.* The commands of one admin client run one after another. Each has a context of its
  own with `CommandTimeout`, which does not end with the socket of the admin, so a client may
  disconnect itself together with others. When it expires, the loop over the local sockets
  and the publication stop, what was applied stays applied and reaches the UI as live
  updates, and the UI gets no error. `Admin.Close` ends the context too, and returns after the
  command has. Commands wait in the handler queue of the socket like
  every event; above its limits the session closes with `handler queue full`, and the UI
  reconnects.
- Each ignored command writes one DEBUG record, each executed one INFO, each failed or
  partial one WARN ([Log records](#log-records)). With `AllowCommands` false the `reason` is
  `read-only` for every event, whatever its name is.

### Supported features

The order is that of the pinned instrumentation; the UI only tests for membership.

| `AllowCommands` | Adapter | Production | Development |
| --- | --- | --- | --- |
| false (default) | any | `AGGREGATED_EVENTS` | `AGGREGATED_EVENTS`, `ALL_EVENTS` |
| true | with `SocketCommander`, as the memory adapter | `EMIT`, `JOIN`, `LEAVE`, `DISCONNECT`, `MJOIN`, `MLEAVE`, `MDISCONNECT`, `AGGREGATED_EVENTS` | the same, then `ALL_EVENTS` |
| true | without it | `EMIT`, `AGGREGATED_EVENTS` | `EMIT`, `AGGREGATED_EVENTS`, `ALL_EVENTS` |

`JOIN`, `LEAVE` and `DISCONNECT` need the capability too, because the UI selects one socket
by a room filter, the same operation as the bulk forms. The adapter of the admin namespace decides:
one factory builds the adapters of all namespaces. Where the adapter of the selected namespace
alone lacks the capability, the command is ignored.

### Server ID

The UI keys servers by `serverId`, sums the counts of all it has seen, unhealthy ones
included, and removes none by itself. An ID that changes with every start would therefore
count a restarted server twice until the page is reloaded.

- The default is the host name. It survives a restart, so the restarted server keeps its
  entry. The UI merges each `server_stats` into that entry, and the array `namespaces` by
  index: a namespace that the restarted server no longer has stays in the dashboard until the
  page is reloaded, or, when it was not the last one by name, one after it counts twice until then.
  The same holds after the removal of a dynamic namespace (ROADMAP 2.3F): the last entries of the
  longer list stay.
- Servers that would share it need an explicit `ServerID` each: two processes on one host,
  containers with the same host name, several `Server` values in one process. Within one
  process a second `Instrument` with the default ID returns an error until `Admin.Close` of
  the first. Across processes nothing detects it: the UI then shows the servers as one.

### Differences from the pinned instrumentation

| Upstream | Go | Reason |
| --- | --- | --- |
| `session` precedes the CONNECT packet | every event follows it | see [Order](#order) |
| an admin client gets the `room_joined` and `socket_connected` of its own socket before `config` | its own socket is in `all_sockets` only | the snapshot is taken after its CONNECT packet was written |
| the first `server_stats` comes with the next tick | it follows `config` or `all_sockets` | the dashboard is filled at once |
| development mode and commands are the defaults | production mode, read-only | detailed data and commands are opt-in |
| all headers, `query` and `url` are sent as received | some are omitted or read `[redacted]`, see [Redaction](#redaction) | an admin does not need the credentials of a client |
| `clientId` is the first 12 characters of the Engine.IO session ID | 12 characters of a hash of it | an opaque key is all the UI needs |
| `socket_updated` precedes `socket_connected` for data set in a middleware | not sent; `socket_connected` carries the data | the UI ignores it |
| changing a member of `socket.data` is observed | `SetData` is; mutating the stored value is not | Go values have no change notification |
| the sockets of a closed session: each `socket_disconnected`, then each `room_left` | per socket, see [Order](#order) | each socket ends under its own lock |
| a session that the server closes for a bad packet: reason `forced close`, `forced server close` or `transport error` | `parse error`; `write buffer full` and `handler queue full` for the limits | the reasons of the v2 runtime (ROADMAP 2.3) |
| bulk operations and `all_sockets` follow the order of connection | no order between sockets | the adapter keeps none |
| `namespaces` in the order of creation | sorted by name | stable without a creation order in the API |
| a command to a namespace that does not exist creates it | ignored | see *Namespace* above |
| `emit` works on every namespace | not on the admin namespace | see *Namespace* above |
| `aggregatedEvents` start with the server | with the first admin client | nobody reads the earlier ones |
| the default `serverId` is the host name, in a cluster worker with `#` and the process ID | the host name | see [Server ID](#server-id) |
| arguments of any size are sent | above `MaxPayloadBytes` they are omitted | bounded memory |
| `all_sockets` holds every socket | at most `MaxSockets`, and what fits one message | see [Large servers](#large-servers) |
| a socket record of any size is sent | above half of `MaxEventBytes` with empty `headers`, `query`, `url` and `data` | one record does not fill the message, see [Large servers](#large-servers) |
| a command whose arguments are missing or of a wrong type runs: `_disconnect` without `close` disconnects | ignored | see *Arguments* above |
| the store in memory never forgets a session | it ends after `SessionTTL`, and with more than 10 000 the first to expire is dropped | see [Sessions](#sessions) |
| any number of admin clients | in development mode `MaxDevelopmentClients`, then `too many admin clients` | see [Check](#check) |
| `data` of the admin's own socket is its `socket.data` | the object with the member `adminView` | the state of the view, see [Large servers](#large-servers) |

### Comparison with the fixtures

A test of 5L-B runs the actions of each scenario against a Go server and compares the packets
that the admin client receives. A step is identified by its title, which is unique within its
scenario. The scenarios with a mode or options that are not the Go defaults set them
explicitly. The Go server passes with exactly the rules below; any other difference is a
failure, a missing or an additional member of an object included. For a step in the second
table, that table applies first and the rules for every step to the rest.

**Rules for every step**

| Subject | Rule |
| --- | --- |
| IDs (`id`, a room that is an ID, `clientId`, the session ID) | one-to-one mapping from the label in the fixture to the Go value, the same through the whole scenario |
| event times, dates inside event arguments, `issued`, `time`, `timestamp`, `uptime`, `pid`, `hostname` | type and form only, not the value |
| `serverId` | equal; where the fixture has the default, equal to `hostname` |
| order | equal for the events about one socket, but the `room_left` that follow its `socket_disconnected` are a set; not compared between sockets |
| `all_sockets`, `rooms`, `namespaces`, `aggregatedEvents` | sets; `namespaces` of Go is sorted by name |
| order of object members | not compared |
| `headers`, `query`, `url` | only names the action sets itself are compared, the others depend on the client library; `authorization` and `cookie` must be absent, and names in the default `RedactNames` must have the value `[redacted]`, percent-encoded in `url` |
| `server_stats` | the Go server sends it by its own timer: where the fixture step has none it is ignored, where it has one the last one of the step is compared, once the counts have settled. The one that follows an admission is required by the second table and is not ignored. The period and the first `aggregatedEvents` have a test of their own ([Verification](#verification), statistics) |
| `adminView` | `data` of the admin's own socket in `all_sockets` is compared without this member, and a `socket_updated` of that socket is ignored in every step; the truncation test checks both |
| `rawConnection`, `rawDisconnection`, `packetsIn` | the test clients send and close as `socket.io-client` does, and close while the server writes nothing to them; per type and subtype, the sum since the previous step with `server_stats` equals the sum of the fixture, whose entries with the timestamp of the step in which the first admin client connects, or an earlier one, are left out |
| `packetsOut` | not compared with the fixture, whose admin events differ in number; the sum of the scenario equals the number of Socket.IO messages, each attachment one more, that all clients of the test received from the CONNECT answer of the first admin client on, up to the last `server_stats` and without it and the `adminView` before it, which are sent when the counts are taken. The counts are those of the first admin client, which stays connected |
| `bytesIn`, `bytesOut` | present and positive in exactly the seconds that have `packetsIn` or `packetsOut` |

**Expected deviations**

| Scenario | Step | Go result |
| --- | --- | --- |
| every one | every step in which an admin client is admitted, with or without a login | in this order CONNECT, `session` where the fixture has it, `config`, `all_sockets` where the fixture has it, `server_stats` with an empty `aggregatedEvents`; no `room_joined` and no `socket_connected` of the admin's own socket |
| `development` | the session connects to a second namespace | no `socket_updated` |
| `development` | the server deletes a member of data | skipped: `SetData` replaces the whole value and reports it, there is no change of a member |
| `development` | statistics after disconnections; end of the scenario | no `/unknown` in `namespaces` |

## Modes

Production mode sends `session`, `config` and `server_stats` only; it registers no observer.
Development mode adds the per-socket events. It exposes handshakes, socket data and event
arguments of every client to each admin, and its cost grows with the event rate.

The admin namespace is part of what the UI shows: admin sockets appear in `all_sockets`, in
the connection and room events and in `namespaces`, and the Engine.IO counters include their
traffic. Events of the admin namespace are never reported: the observer callback discards
them before any queue, so reporting an event produces no further event. One server has one
instrumentation, because two would report each other's events without end: `Instrument`
refuses options that are already instrumented ([Lifecycle](#lifecycle)).

## Authentication

### Admission

Only a socket whose own CONNECT passed the check of the module receives an admin event or runs
a command.

- `Instrument` wraps `Options.Adapter`. The factory it returns, called for the admin
  namespace, first registers the middleware, `OnConnect` and `OnRaw` of the module and then
  calls the factory it wraps. A namespace accepts a CONNECT only after its factory returned
  (ROADMAP 2.2, *Registration in the factory*), so the namespace never exists without the
  check, whoever creates it. Until `Start` has succeeded the middleware rejects every client.
- `Options.Namespace` is normalized as `Server.Namespace` does it (ROADMAP 2.2, *Names*):
  `admin` is `/admin`. The factory, the validation and `PreviewExclude` use that name.
- The factory binds the instrumentation to the namespace it builds and refuses a namespace
  of another server, which is how a second server built from the same options is found. When
  the factory it wraps returns an error, it releases the binding of that namespace and returns
  that error. The registrations are gone with the namespace, and the next `Server.Namespace`
  or `Start` builds it again (ROADMAP 2.2, *Creation*). A factory of the application around
  that of the module can fail, or give up, after the module has bound the namespace. That binding
  then stays with the server until `Start`: the next creation of the namespace by the server is
  bound beside it, and another server is still refused. `Start` takes the namespace that the
  server has. From then on the factory refuses every namespace, and a call of it that is still
  running for an earlier creation changes nothing, whenever it returns.
- A fallback of the application, an adapter of its own when the broker cannot be reached, belongs
  in the `Options.Adapter` that is given to `Instrument`. In a factory around the returned one it
  gives the server a namespace whose binding the failed call has released: every `Start` then
  returns `admin: the server was not built from the options that Instrument returned`, and the
  middleware rejects every client for the life of the server.
- After the factory it wraps has returned an adapter, the factory of the module does nothing
  that can fail, so it never returns an error while it holds an open adapter. An adapter
  that is returned into a shutdown is closed by the server (ROADMAP 2.2, *Shutdown*).
- The middleware marks a socket after a successful check and removes the mark when the context
  of the socket ends, which every end of a socket does at once: a rejection by a later
  middleware, a deadline, or a second CONNECT that ends a pending one (ROADMAP 2.3, *Packets by
  state*). Every send and every command handler tests the mark; a socket without it
  is disconnected and gets nothing.
- The module registers first and so owns the namespace: its middleware runs before any
  other, and a registration of `OnConnect` or `OnRaw` by the application fails as a
  duplicate, in the factory that the module wraps too. A factory of the application that registers
  callbacks on every namespace leaves out the admin namespace, and so does the `Match` of a
  dynamic namespace (ROADMAP 2.3F): otherwise a client could create it before `Start`.

### Check

- Exactly one of `Authenticate` and `DisableAuth` is set; otherwise `Instrument` returns an
  error. `Start` logs `DisableAuth` at WARN: with it, everyone who can reach the server, and
  every web page of an origin that its transports accept, can use the admin namespace.
- The CONNECT payload is `{username, password}` or `{sessionId}`. A malformed payload is a
  failed login.
- A `sessionId` that the store knows is accepted. Otherwise the credentials are checked when
  the payload has them. A missing or empty username or password is rejected without a call
  of `Authenticate`, so an `AuthFunc` over a directory service never sees an empty password.
  A session ID above 128 bytes is unknown without a call of the store.
- Every failure is the CONNECT_ERROR message `invalid credentials`, the only text for which
  the UI opens its login dialog on a reconnection. To keep it so, the context of the store
  and of `Authenticate` ends one second before `ConnectTimeout` (10 s by default), or after
  half of it when it is below two seconds. A result that comes after the end of the context
  is a failure, whatever it is. An `AuthFunc` or a `SessionStore` that ends its goroutine with
  `runtime.Goexit` breaks its contract, and the client gets another text.
- The check runs in the CONNECT task of the client; the module starts no goroutine for it.
  The task keeps its slot until the check has really returned, after its deadline too, and a
  session has `MaxConcurrentConnects` slots, four by default (ROADMAP 2.3, *CONNECT tasks*).
  Checks that do not end are therefore bounded for each session, and an `AuthFunc` has to
  return when its context ends. One that returns only after `ConnectTimeout` changes nothing
  any more: the server has answered with the CONNECT_ERROR of that timeout, for which the UI
  opens no login dialog on a reconnection.
- An error of the store on a lookup counts as an unknown session, one of `Authenticate` as a
  failure.
- `BasicAuth` compares SHA-256 digests of the username in constant time and runs bcrypt on
  the password for every username, so that the time of a check does not depend on it. It
  accepts the `$2a$`, `$2b$` and `$2y$` prefixes and rejects a malformed hash at
  construction. At most four checks of one `BasicAuth` value run at once; the others wait
  within their context, so logins cannot take every CPU.
- bcrypt cannot be interrupted. A check of `BasicAuth` whose turn comes with less than two
  seconds of its context left, or instead with less than half of the time it had at the call
  when that was below four seconds, fails without running bcrypt. With the default
  `ConnectTimeout` a check that runs bcrypt thus has two seconds before its context ends and
  three before `ConnectTimeout`: a hash that takes up to two seconds is answered with its
  result, and one that takes up to three with `invalid credentials`. The exception is a
  slower hash, from a high cost on a slow machine: its answer can come after
  `ConnectTimeout`, with the result described above. Choose a cost that the server checks
  in well under two seconds.
- In development mode at most `MaxDevelopmentClients` clients (default 8) are connected. A
  further one with valid credentials is refused with the CONNECT_ERROR
  `too many admin clients`. The login dialog shows this text. A page that was connected before stays
  disconnected and has to be reloaded, because `socket.io-client` does not repeat a CONNECT
  after a CONNECT_ERROR. Production mode has no limit; a client costs one packet in two
  seconds.
- A connection that is lost without a close, after a change of network for example, keeps
  its place until its session ends with `ping timeout`. The pages that reconnect meanwhile
  count beside their old connections, and those above the limit are refused as described.
  Set `MaxDevelopmentClients` to twice the number of pages that are open at the same time:
  the default serves four such pages, and eight that do not lose their connections together.

There is no rate limit and no lockout. A client without credentials can guess passwords as
fast as four concurrent bcrypt checks allow and delay other logins by occupying them. Every
failure is logged with the remote address, so that a proxy or a firewall can act on it; a
deployment that is open to the internet limits access to the server's path there, or in its
own `AuthFunc`.

### Sessions

- A login with credentials creates a session: 16 bytes of `crypto/rand` in hex, saved with
  `SessionTTL` (default 24 h) and sent as `session`. The lifetime is fixed at login and is
  not extended by use. If the save fails, the login succeeds without `session`. A login with
  a session ID sends no `session`.
- After a page load the UI holds only the session ID. A page that logged in through the form
  repeats its credentials on a reconnection, which creates another session.
- The module saves the session before the client is admitted. A login that is then refused with
  `too many admin clients` or by a middleware of the application leaves a session in the store, whose
  ID nobody receives, until its TTL has passed.
- Credentials and session IDs are never logged, never stored in `SetData` and never sent to
  another admin client. Packets of the admin namespace have an empty preview
  (`PacketInfo.Preview`), also when `PayloadPreviewBytes` is set: `Instrument` adds the
  namespace to `Options.PreviewExclude`, see [Hooks](#hooks-reused-from-stage-24). The errors of
  `Authenticate` and of the store are logged as they are, so their text must have neither: a client of a
  database that quotes its key in an error needs a wrapper that leaves the ID out.

A session ID is a bearer token without an identity: the store does not know whose it is, and
the records of commands name the socket, not a user. Changing the password ends neither a
session nor a connection, and a connection may outlast `SessionTTL`. To revoke access:

1. change the credentials, which needs a restart when they are arguments of `BasicAuth`;
2. clear the store: `MemorySessionStore.Clear`, the restart, or the deletion of the keys of a
   shared store, whose sessions survive a restart;
3. end the connections: the restart, the call `Namespace.Commands().DisconnectSockets` on the
   admin namespace by the application, or `_disconnect` without a filter on the admin
   namespace from the UI, which needs `AllowCommands`.

A login whose check began before step 1 can still save a session or connect after steps 2
and 3. Repeat both once `ConnectTimeout` has passed since step 1; an `AuthFunc` that honours
its context has returned by then.

### Log records

The module logs through `Namespace.Logger()`.

| Message | Level | Keys |
| --- | --- | --- |
| `admin: authentication disabled` | WARN | `nsp` |
| `admin: login` | INFO | `sid`, `remote_addr`, `by` (`credentials`, `session`, `none`) |
| `admin: login failed` | WARN | `sid`, `remote_addr`, `reason` (`credentials`, `session`, `payload`, `timeout`, `error`, `too many clients`, `not started`), `err` |
| `admin: session store failed` | WARN | `sid`, `err` |
| `admin: command` | INFO | `sid`, `command`, `target`, `room`, `filter`, `sockets` |
| `admin: command failed` | WARN | the same and `err` |
| `admin: command ignored` | DEBUG | `sid`, `command`, `reason` |
| `admin: view truncated` | WARN | `sid`, `shown`, `connected`; once per connection |
| `admin: queue overflow` | WARN | `sid`, `dropped` (since the last such record of the client), `delay` until the synchronization |

`sid` is the ID of the Engine.IO session, as in the records of the server.
`remote_addr` is the peer address of the connection, not a header; behind a proxy it is that
of the proxy. `command` is the name of the event, for an ignored one cut at 64 bytes, because the
client chooses it. `target` is the namespace with its slash, `room` is empty for `_disconnect` and
`emit`, and `sockets` is the number of local sockets that the command was applied to, also with an
`err`. The `reason` of an ignored command is `read-only`, `unknown command`, `arguments`,
`unknown namespace`, `admin namespace` (an `emit` to it) or `unsupported` (an adapter without
`SocketCommander`). `not started` is also the reason after `Admin.Close`. `payload` has no `err`,
because the text of the error could quote the payload. `error` is an error of `Authenticate`, or
the end of the context because the client left.

## Redaction

The handshake never contains `auth`, and its headers never contain `authorization`, `cookie`
and `proxy-authorization` (`socketio.RedactHandshake`). On top of that:

- `RedactNames` lists header and query parameter names, compared without case, whose values
  are replaced by `[redacted]`, in `headers`, `query` and the query string of `url`. The
  default is `DefaultRedactNames()`: `set-cookie`, `referer`, `x-api-key`, `x-auth-token`,
  `x-csrf-token`, `cf-access-jwt-assertion`, `sec-websocket-key`, `access_token`,
  `refresh_token`, `id_token`, `api_key`, `apikey`, `auth`, `jwt`, `password`, `secret`,
  `session`, `token`. It covers common names and is not complete: an application with
  secrets under other names adds them. In `url` the value of a name that cannot be decoded is
  replaced too.
- `RedactData` and `RedactArguments` receive the socket data and the event arguments and
  return what is sent. They are nil by default: development mode sends both as they are. They
  own what they receive. They are not called for a socket without data nor for arguments that are
  omitted for their size.
- Data that is not valid JSON in UTF-8 after `RedactData`, or that `all_sockets` cannot hold, because
  it is nested too deep or has an object in the form of an attachment placeholder, is sent as `{}`: one
  socket does not spoil the list of all. Arguments that are not valid after `RedactArguments`
  are omitted ([Buffering and overflow](#buffering-and-overflow)).
- `handshake.address` is computed after redaction, so a proxy header in `RedactNames` gives the
  address `[redacted]`.

Redaction runs on the worker of the admin client, before a record is written.

## Buffering and overflow

The observer callback puts a record into the queue of each development client whose view
has the socket, and returns. It sends nothing, runs no application code and does not wait for
a client. One worker per admin client encodes, redacts and sends.

- The queue is bounded by `QueueRecords` (default 8192) and `QueueBytes` (default 8 MiB). An
  event counts its arguments and attachments, a room its name, every record 256 bytes more.
- The *view* of a client is the set of sockets the UI of that client knows, at most
  `MaxSockets` ([Large servers](#large-servers)). The callback drops an observation of a
  socket outside the view before it copies or queues anything, so the load of a queue follows
  its view and not the server. The arguments of an event are copied once for the queues that
  take it, and not at all when none does.
- The exception is the start of a synchronization
  ([Snapshot and live updates](#snapshot-and-live-updates)). From the attachment of the queue
  until the worker has the snapshot, the view is not known and the queue takes every
  observation of the server. It may overflow then.
- The snapshot is not part of the queue. It is bounded by `MaxSockets` references and their
  room names, and the worker encodes one socket at a time into the one message that carries
  them.
- The worker sends at most half of the outbound budgets of the session, then waits in
  `Socket.Flush`, so that a burst fills the admin queue and not the outbound queue, whose
  overflow closes the session.
- On overflow the queue is discarded and the view of this client is *stale*: the worker logs
  the number of dropped records at WARN, marks the view (see below), waits and synchronizes
  again on the same connection. The new `all_sockets` replaces everything the lists of the UI
  show, so a partial view is never continued. Neither a login nor a reconnection is needed.
- The wait is 1 s after the first overflow and doubles with each further one, up to 60 s. An
  overflow that comes 60 s or more after the last synchronization was completed starts at
  1 s again; one that comes earlier, or during a synchronization, does not. The time of the
  overflow counts, not that at which a worker that waited for the client finds it. While the wait
  lasts nothing is collected for the client, which still gets `server_stats`. Under a
  constant overload the wait therefore stays at 60 s: the view is refreshed about once a
  minute, is marked as stale in between and costs one snapshot a minute.
- While the worker waits for a client that takes no messages, the `server_stats` that are due
  become one with the counts of all, at most 500 entries, about 100 seconds; the oldest are lost.
- An event that no message can hold, such as `room_joined` with a room name of nearly
  `MaxEventBytes`, is not sent and counts as dropped.
- A client that stops reading while the server writes to it is ended after `WriteTimeout`
  (10 s by default) with `transport error`, on both transports. A client that only stops
  polling, or whose connection still takes the data while it answers no PING, is ended by
  the heartbeat of its session with `ping timeout`. Until then it holds at most its queue,
  half of the outbound budget and one `all_sockets`.
- Event arguments above `MaxPayloadBytes` (default 64 KiB) are not copied; `args` is then
  `[name, "[omitted: N bytes]"]`, and a name above 256 bytes is cut. The same form replaces
  arguments that the codec cannot nest in the admin event. N is the size of the arguments with the
  event name and the attachments, and is what `MaxPayloadBytes` bounds.

### Large servers

`all_sockets` is one message and cannot exceed `MaxEventBytes` (default 1 MiB), which holds
about 1000 sockets of browsers. The view of an admin client has at most `MaxSockets` sockets
(default 1000):

- The snapshot takes the admin's own socket and then others, in no particular order, up to
  `MaxSockets`; those whose records do not fit in the message are left out. The view is then
  *truncated*.
- A record above half of `MaxEventBytes`, or above what a message of a smaller `Engine.MaxPayload`
  carries, is sent with empty `headers`, `query`, `url` and `data`; one that is still above it is
  left out, except the own socket. That keeps its `adminView`, and is then listed with the room of
  its ID only and an empty `address`, which a header can make as large.
- A record up to that size counts whole, so a few clients with large records can fill the message and
  leave out the others: two whose request headers have nearly 512 KiB each are enough with the default
  `MaxEventBytes`. `net/http` admits headers of 1 MiB by default. A server whose clients are not trusted
  sets `http.Server.MaxHeaderBytes` to what they need, and does not put large values of a client into
  `SetData`, or drops them in `RedactData`.
- Live updates and events are sent for the sockets of the view only. A socket that connects
  joins the view while it has fewer than `MaxSockets`, otherwise the view becomes truncated.
  A socket that was left out does not appear before the next synchronization, which follows
  an overflow or a new connection of the page.
- `server_stats` always has the full counts, so the dashboard and the namespace list of a
  truncated view are right.

The state is shown in the `data` of the admin's own socket, on the page of that socket:

```json
{"adminView": {"state": "truncated", "shown": 1000, "connected": 5000, "dropped": 0}}
```

- `state` is `complete` when every connected socket is in the view, `truncated` when some
  were left out, and `stale` from an overflow to the next `all_sockets`. `shown` is the
  number of sockets in the view, and in a stale view, which has none, the number that was sent
  last, which is not that of the sockets the UI still lists; `connected` the number of connected sockets of the server
  and `dropped` the number of records dropped since the connection.
- The member is always sent, `complete` included: the UI displays a later change only of a
  member that the socket already had when it was listed.
- It is in the own socket of every `all_sockets`. A `socket_updated` of that socket carries
  it at once when `state` changes, and before the next `server_stats` when only a number
  changed.
- Each admin sees only its own. In the view of another admin the `data` of this socket is
  `{}`. What the application stores with `SetData` on a socket of the admin namespace is shown to no
  admin and gives no `socket_updated`.
- An `all_sockets` does not reach a page of one socket that is open in the UI. After a
  synchronization such a page of the own socket still reads `stale`, and that of a socket
  that is gone still shows it as connected, until the page is opened again. The lists are
  right at once.

### Design load

One server with 10 000 connected sockets, eight development clients with the default view of
1000 sockets, and 1000 records of 1 KiB per second for each client from the sockets of its
view, over polling with a round trip of 100 ms. Under this load a synchronization completes
and no queue overflows: 8 MiB hold more than six seconds of it, and one poll carries up to
half of the outbound budget, 512 messages.

The load includes one burst, a broadcast to all 10 000 sockets. Each queue takes the records of
its view at once, 999 because the own socket of the admin is in the view and gets no broadcast of
another namespace, about 1.2 MiB with their overhead; the other 9001 cost it nothing.
Only a broadcast that falls between the attachment of a queue and its snapshot reaches the
queue with all 10 000 records, more than `QueueRecords`: that synchronization is repeated
after the wait. Above this load the rules of the overflow apply.

### Rejected options

`Instrument` returns an error, naming the option, when

- a number or duration is negative, `Mode` is unknown, or the normalized `Namespace` is `/` or
  cannot be the name of a namespace;
- both or neither of `Authenticate` and `DisableAuth` are set;
- the options of the server are already instrumented ([Lifecycle](#lifecycle));
- `ServerID` is empty and another instrumentation of the process uses the default;
- in development mode, with the defaults of `socketio.Options` applied:
  `OutboundQueueBytes` is below twice `MaxEventBytes`, so that `all_sockets` would not fit
  half of it; `OutboundQueueGroups` is below 16; `MaxEventBytes` is below 64 KiB;
  `MaxPayloadBytes` is above half of `MaxEventBytes`; `QueueBytes` is below twice
  `MaxPayloadBytes`; the largest message of the server, which is `Engine.MaxPayload` or else the
  `MaxPayload` of its websocket transport, is below 64 KiB or below twice `MaxPayloadBytes`.

A larger view needs a larger `MaxSockets` and a larger `MaxEventBytes`, which is also the
inbound limit of every client of the server.

## Snapshot and live updates

`Server.Snapshot` returns connected sockets with a *watermark*, and every observed state
change carries a greater one than the change before it. For one admin client in development
mode the worker:

1. sends `session` and `config` and waits in `Socket.Flush`, which returns after the CONNECT
   packet was written: from here on the socket is connected and in every snapshot;
2. attaches the queue of the client, which starts to collect every observation of the
   server, and registers the server's observer when this is the first such client;
3. takes the snapshot, with watermark W and its own socket included, and sets the view: from
   here on the callback queues for this client only what concerns a socket of the view;
4. sends `all_sockets` and a `server_stats` with an empty `aggregatedEvents`; a socket whose
   record did not fit leaves the view. The synchronization is now *complete*;
5. sends the collected records in order, without the state changes at or below W and without
   the records of sockets outside the view, and then the live ones.

A synchronization after an overflow repeats steps 2 to 5.

The worker sets the view under the lock of the queue and admits in the same step the sockets
whose connection is already in the queue, while the view has room. The callback admits the
later ones under that lock. No record of a socket of the view is dropped this way, and none
of another socket is queued after step 3.

Attaching before the snapshot makes a missed change impossible; dropping at or below W makes
a repeated one impossible. A repeated `room_joined` would show a socket twice, and a repeated
`socket_connected` would resurrect one that has ended. Event reports and transport upgrades
carry no watermark and are always sent for a socket of the view: the first only extend the
event list, and an upgrade is idempotent. Records of one socket are queued in watermark
order; those of different sockets may not be, so the worker compares each record.

The **synchronization boundary** is one read-write lock of the server. Every change of
observed state holds it for reading, from the change to the return of the observer callbacks;
`Snapshot`, `Observe` and `stop` hold it for writing. The rules for the root:

- Observed state is the set of namespaces, the set and state of sockets, room membership and
  `SetData`. Each change happens under the boundary and, for one socket, also under its own
  lock, in the one function that ROADMAP 2.3 gives it (*Membership and data have one path*),
  so the changes of a socket are ordered. Emitting and dispatching do not take the boundary.
- The lock order is: lock of the socket, boundary, and under it one of three kinds, which are
  never held together: the lock of the adapter, the locks that `Observer.Notify` takes, and
  the lock of a registry, which is the sockets of a namespace or the set of namespaces
  of the server. A change enters the boundary once and acquires no lock of another kind
  inside it, neither that of the session nor that of another socket.
- A registry lock is innermost. A change takes it inside the boundary, because two changes
  hold the boundary for reading at the same time; a lookup, such as that of `Deliver` or of
  an arriving packet, takes it alone. Nothing is locked or called while it is held, so a
  lookup never waits for a snapshot.
- `Snapshot` takes no socket lock. It copies at most `limit` references under the registry
  locks, releases them and then reads the rooms. It never walks the other sockets, for which a
  namespace keeps its connected sockets in a slice apart from those that wait for their CONNECT ack:
  `NamespaceInfo.Sockets`, in a snapshot and in `Server.Namespaces`, is a counter of the
  namespace that changes under the boundary.
- `Observe`, `stop` and `Snapshot` wait until the running callbacks have returned, and while
  they wait every change of the server waits. They are not called from `Notify` or while
  holding a lock that `Notify` takes.
- `Snapshot` calls `Adapter.SocketRooms` under the write lock. It relies on the rule of
  ROADMAP 2.2 that this method neither blocks nor calls `LocalSockets`.
- The creation of a namespace is reported before a CONNECT or a caller of `Server.Namespace` finds
  the namespace. One that fails, or that shutdown overtakes, is not reported.
- The removal of an idle dynamic namespace is one read section: the server decides it and takes the
  namespace out of its set under the registry lock, and reports `ObserveNamespaceRemoved`. All its
  sockets have been reported as ended before. The next creation of the name waits for that report,
  so its own comes later. The adapter is closed outside the boundary. The end of the server removes no
  namespace.
- A socket is in a snapshot, and its connection is reported, once its CONNECT packet is
  queued, and before a `Socket.Flush` that waited for that packet returns. Before that nothing about it is reported, so a rejected CONNECT is never seen; the
  report of the connection has the rooms it joined until then.
- Ending a socket marks it closed, removes the membership and reports the disconnection with
  the rooms it was in, inside one read section. There is no separate report for these rooms.
- `ObserveRoomJoined` and `ObserveRoomLeft` report actual changes. `Adapter` does not return
  them, so the root compares with `SocketRooms`, and only while an observer is registered. A
  call that changes several rooms is one read section and gives one report for each room.
- No application code runs under the boundary (ROADMAP 2.3, *No application code under a
  lock*). `Observer.Notify` is the exception named there and keeps its rules: the callback of
  the module takes short locks of its own, does not log, encode or redact, and calls nothing
  of the server. `Data` is encoded by `Socket.Snapshot` later and may be newer than W, which
  the following `ObserveDataUpdated` repeats.

The module keeps the same order. An upgrade stores the new transport of its session and then takes
the lock of each queue; the callback reads the transport of a new socket under that lock, so one of
the two tells the client. One mutex serializes the arrival of the first development
client with `Observe` and the departure of the last with `stop`; `Notify` never takes it. The
list of clients is replaced as a whole and read by `Notify` without a lock, and the lock of
each queue is held only to test or change the view and to append or take records. The worker
holds none of them when it calls `Snapshot`.

A snapshot pauses connects, disconnects, room changes and `SetData` of the whole server while
it copies the rooms of up to `MaxSockets` sockets. A `Join` or `SetData` that waits for it
holds the lock of its socket, so emits to that socket, the rest of a broadcast that reaches it
and the reader of its session, which processes acknowledgements and PONG, wait as long.
`BenchmarkServerSnapshot` measures the pause ([Verification](#verification)): it does not grow
with the sockets of the server, and [CHANGELOG](../v2/CHANGELOG.md) has the numbers.

## Lifecycle

`Instrument` is called before `NewServer`: it adds hooks and wraps the adapter factory.
`Start` creates the admin namespace and admits clients. Goroutines and the ticker exist only
while an admin client is connected, and the observer is registered only while one is connected
in development mode. Without one, the hooks keep the number of polling sessions and, in
development mode, the transport of each session, and nothing else.

- One `Instrument` belongs to one server, and one server has one. `Instrument` returns an
  error for options that an earlier call returned: it recognizes its own factory in
  `Options.Adapter`. It cannot when a factory of the application wraps that factory. The
  factory of each instrumentation therefore passes a mark in the context of the factory it
  calls, and one that finds the mark of another fails, so that no namespace of such a server
  can be created. A factory of the application that calls another has to pass on the context
  it received.
- `Start` returns an error for a server that was not built from the returned options, which
  keeps a namespace of that name without the functions of the module, after a
  `Start` that succeeded, and for a second server built from the same options, whose admin
  namespace cannot be created. The hooks cannot tell two such servers apart, so until then
  the counts mix both. A `Start` that failed, by its context or by an error of the factory,
  can be called again ([Admission](#admission)).
- A worker starts in `OnConnect` and follows `Socket.Context`, not `OnDisconnect`. Both report
  every end after an `OnConnect` that returned nil, one before the CONNECT ack included, but
  `OnDisconnect` runs only after the command that is running has returned.
- `Server.Shutdown` and `Server.Close` end the admin clients like all others, at the
  transport, and the UI reconnects to the restarted server. A page that logged in through the
  form repeats its credentials. After a page load it has only the session ID, which
  `NewMemorySessionStore` forgets with the process: the UI then stops at the login dialog.
  With a shared store it logs in.
- `Admin.Close` stops the instrumentation of a running server: it rejects later connections,
  ends the admin sockets with a DISCONNECT, after which the UI does not reconnect, waits for
  the workers, releases the observer and the default server ID. It is idempotent and works
  before `Start` and after the end of the server.
- After `Admin.Close` returned, no goroutine of the module remains. `Server.Shutdown` that
  returned nil waited for the callbacks, but not for the workers, and `Server.Close` waits
  for neither; the workers end by themselves right after. An application that has to know
  calls `Admin.Close` after them.
- The worker of a client that has ended calls functions of the application for the socket or the event
  at which it is and for no other one, and then ends. The place of the client in
  `MaxDevelopmentClients` is free before that.
- A hook or a log handler that ends the goroutine of the statistics with `runtime.Goexit` costs the
  clients one `server_stats` at most.
- A log handler that ends its goroutine with `runtime.Goexit` in the record `engineio: session
  open`, `engineio: upgrade end` or `engineio: session close` leaves the statistics wrong for the
  life of the server: `pollingClientsCount` stays one too high after the first two, and the module
  keeps the transport of the session after the last.
- `Admin.Close` waits for a worker that may run `RedactData`, `RedactArguments` or a
  `MarshalJSON` of the application. It must not be called from one of them, nor from a hook or a
  log handler of the server, which can run on a goroutine that it waits for.
- `RedactData` and `RedactArguments` must not panic, which ends the process as in a handler, nor
  end their goroutine with `runtime.Goexit`: the admin client is then disconnected.

## Connecting the UI

The server URL in the UI has no namespace; the namespace, the path (default `/socket.io`)
and WebSocket-only are advanced options. The UI requests with credentials, polling first.

- By default both transports serve browsers of the same origin only. A UI on another origin,
  the hosted one included, needs `polling.Transport.CheckOrigin` to accept that origin, which
  adds `Access-Control-Allow-Origin` with the origin and `Access-Control-Allow-Credentials`,
  and `websocket.Transport.CheckOrigin` too. Without the first the UI cannot connect, unless
  the WebSocket-only option is set; without the second it stays on polling. Accept the exact
  origin, for example `https://admin.socket.io`, not every origin.
- `CheckOrigin` applies to the whole server, not to the admin namespace: an accepted origin
  gets access with the cookies of the browser to every namespace. A self-hosted UI on the
  origin of the application needs no additional origin.
- With `DisableCORS` the proxy or middleware that adds the CORS headers has to send both.
- The hosted UI is an HTTPS page, so the browser requires HTTPS of the server, except on
  `localhost`. Chrome asks for a permission before a page on the internet reaches `localhost` or a
  private address; without it the UI shows `xhr poll error`.
- The page of the UI loads its font from `fonts.googleapis.com` and its icons from
  `cdn.jsdelivr.net`. Where the browser reaches neither, a self-hosted UI works too, but its buttons
  have no icons.
- *Parser* in the advanced options stays at the built-in one: the server has no MessagePack parser.
- The UI starts to reconnect by itself only after its first successful connection; before that
  a failure leaves the login dialog open.

## Root package additions

Contract of 5L-B; the status above names what is declared. All are additive to the frozen
contract ([API.md](API.md#frozen-contract)).

```go
package socketio

// Watermark is a position in the state changes of one Server. Greater is later. Watermarks
// of different Server values, or of a restarted process, do not compare.
type Watermark uint64

type ObservationKind int

const (
	ObserveNamespaceCreated ObservationKind = iota + 1
	ObserveSocketConnected
	ObserveSocketDisconnected
	ObserveRoomJoined
	ObserveRoomLeft
	ObserveDataUpdated
	ObserveEventReceived
	ObserveEventSent
	ObserveNamespaceRemoved // a dynamic namespace; it has a watermark
)

// Observation is one change or event. Observers ignore kinds they do not know.
type Observation struct {
	Kind      ObservationKind
	Watermark Watermark // of a state change; zero for the two event kinds
	Time      time.Time
	Info      SocketInfo // only Namespace and Pattern are set for the two kinds of a namespace
	Socket    *Socket    // nil for these two
	// Rooms are the rooms of the socket when it connected or ended, in no particular order; owned
	// by the observer. They are not reported as joined or left.
	Rooms  []Room
	Room   Room   // of ObserveRoomJoined and ObserveRoomLeft
	Reason string // of ObserveSocketDisconnected
	// Packet is the EVENT of the two event kinds: Data is the argument array with the event
	// name first. It is borrowed and valid only during the call; the observer must not modify
	// it.
	Packet parser.Packet
}

// Observer receives observations. Notify is called synchronously with locks of the server
// held: it must not block, run application code or call a method of a Server, Namespace or
// Socket; Observation.Info has the ID. It is called concurrently; the calls for one socket are
// ordered. It must not panic or end its goroutine.
type Observer struct {
	Notify func(Observation)
	Events bool // also ObserveEventReceived and ObserveEventSent
}

// Observe registers o until stop is called. A state change that completes after Observe
// returned is observed. After stop returned no state change is delivered; an event call
// that is running may still end. stop is idempotent. Several observers can be registered, and
// each gets every observation.
//
// Observe returns an error matching ErrNamespaceClosed once Shutdown or Close has begun, and an
// error for a nil Notify; stop is nil then. An observer that is registered before sees the
// sockets end.
//
// Observe and stop wait for the running Notify calls, and every state change of the server
// waits meanwhile. Do not call them from Notify or while holding a lock that Notify takes:
// the server would stop.
func (s *Server) Observe(o Observer) (stop func(), err error)

// Snapshot is the state after every change up to Watermark and none after it.
type Snapshot struct {
	Watermark  Watermark
	Namespaces []NamespaceInfo  // all of them, sorted by name, with their full counts
	Sockets    []SocketSnapshot // connected sockets, up to the limit
}

// SocketSnapshot is a connected socket. Socket.Snapshot encodes its handshake and data; the
// data may be newer than the watermark, Rooms are those at it.
type SocketSnapshot struct {
	Info   SocketInfo
	Socket *Socket
	Rooms  []Room
}

// Snapshot returns at most limit connected sockets, those of include first, the others in no
// particular order. A limit below 1 is none. A socket of include that is not connected, or not
// one of this server, is left out. No connect, disconnect, room change or SetData of the server
// completes while it copies their rooms.
//
// Like Observe it waits for the running Notify calls: do not call it from Notify or while
// holding a lock that Notify takes.
func (s *Server) Snapshot(limit int, include ...*Socket) Snapshot

// NamespaceInfo describes a registered namespace. Sockets is the number of its connected
// sockets, read from a counter.
type NamespaceInfo struct {
	Name    string
	Sockets int
}

// Namespaces returns every registered namespace, sorted by name. It walks no sockets.
func (s *Server) Namespaces() []NamespaceInfo

// Snapshot encodes the handshake and the current data as LocalSockets.Snapshot does. It
// works after the socket ended too, and before every middleware has accepted it, with no rooms.
func (s *Socket) Snapshot() RemoteSocket

// Flush waits until the messages queued on the session before the call have been written
// to the transport. The messages of a socket whose CONNECT is not answered yet wait for the
// answer; its Flush waits for them, and that of another socket of the session does not.
// It returns the error of ctx, or one matching ErrSocketClosed, also when the socket ends
// before its messages are written.
func (s *Socket) Flush(ctx context.Context) error

// SendPacket broadcasts the EVENT p, without an acknowledgement ID, to the selection. A packet
// that cannot be encoded or is over a limit of Options does not reach the adapter.
func (b BroadcastOperator) SendPacket(ctx context.Context, p parser.Packet) (BroadcastResult, error)

// MemoryAdapter is the AdapterFactory that a nil Options.Adapter selects.
func MemoryAdapter(ctx context.Context, nsp *Namespace) (Adapter, error)

// SocketCommander is an optional capability of an Adapter, found by type assertion. Empty
// Rooms select every socket of the namespace.
type SocketCommander interface {
	SocketsJoin(ctx context.Context, opts BroadcastOptions, rooms []Room) (CommandResult, error)
	SocketsLeave(ctx context.Context, opts BroadcastOptions, rooms []Room) (CommandResult, error)
	DisconnectSockets(ctx context.Context, opts BroadcastOptions, closeSession bool) (CommandResult, error)
}

// CommandResult counts the local sockets the command was applied to. Published records that
// the broker accepted the command, never that a peer executed it.
type CommandResult struct {
	LocalSockets int
	Published    bool
}

// Commands returns the capability of the namespace's adapter, or nil.
func (n *Namespace) Commands() SocketCommander

// LocalCommander is implemented by the value of Namespace.LocalSockets. An adapter applies
// commands through it, so that they take the path of Socket.Join, Socket.Leave,
// Socket.Disconnect and Socket.Close, and holds no lock that AddAll, Del, DelAll or
// SocketRooms needs during a call. A socket that is gone yields ErrSocketClosed.
type LocalCommander interface {
	Join(sid SocketID, rooms []Room) error
	Leave(sid SocketID, rooms []Room) error
	Disconnect(sid SocketID, closeSession bool) error
}
```

`MemoryAdapter` is declared by stage B3, the others by B1 and B2. `Instrument` relies on
ROADMAP 2.2, *Registration in the factory*: what the factory of the module registers on the
namespace it receives is in force for the first CONNECT.

**Command semantics.**

- A command selects local sockets once, as a broadcast does, and applies to each. A socket
  that ended meanwhile is not counted and is no error; one that is already in the room, or
  not in it, is counted.
- Success means that every selected local socket was handled and, unless `Flags.Local` is
  set or there is no broker, that the broker accepted the command. It is not a confirmation
  by peers.
- `ctx` bounds the local loop and the publication, not remote execution. It is checked before
  each socket; when it ends, the result counts the sockets already handled and the error
  matches `ctx.Err()`.
- A partial result comes with its error; local and publication errors are joined. Nothing is
  retried or undone.
- `DisconnectSockets` returns when the sockets have ended, before their queues are drained
  and before `OnDisconnect` ran, so an admin may disconnect itself. For a socket whose CONNECT
  is not answered yet the disconnection is recorded, as `Socket.Disconnect` does then (ROADMAP
  2.3, *Choices of the runtime*), and the socket is counted. A socket whose handler still runs
  counts toward the 64 ended sockets of its session; above them the session closes (ROADMAP
  2.3, *Resource limits*), also for `closeSession` false.
- The memory adapter never publishes. Built over a `LocalSockets` without `LocalCommander`, it
  returns an error matching `errors.ErrUnsupported`.

**Fire points.** `ObserveEventReceived` fires on the reader for each EVENT of an open socket,
before it is queued for the handler, handled or not, also when the full handler queue cannot take
it and the session closes. `ObserveEventSent` fires once per
recipient when the event enters the queue of the socket; for an event held behind a pending
CONNECT that is when the CONNECT packet is queued, after `ObserveSocketConnected`. A volatile
event that was dropped does not enter the queue, so the UI does not list it, where the
`onAnyOutgoing` listeners of Node get it.
Acknowledgements and control packets are not events; an event that asks for one has its ID in
`Packet.ID`. Both kinds are reported under the lock of the socket and not under the boundary, so they
come after the connection and before the end of the socket. Without an observer the cost is one
atomic load per event and no allocation, and one uncontended read lock and an atomic addition per
state change, whose position counts without an observer too.

| Choice | Reason |
| --- | --- |
| one `Observation` struct and one callback | one queue keeps the order; kinds and fields are additive |
| `Observe` and `Snapshot` separate | one observer serves many admins; observing first and comparing watermarks gives the guarantee of an atomic pair |
| `Rooms` at the connection and at the end | one record for each; a rejected CONNECT leaves no trace |
| `Socket` in the observation and the snapshot, encoded later | encoding calls `MarshalJSON` of the application, which must not run under a lock, and one encoded socket at a time bounds the memory |
| `limit` and `include` of `Snapshot`, counters for `NamespaceInfo.Sockets` | the pause and the memory follow the view, not the server; the admin's own socket is always in it |
| `Packet` borrowed | its `Data` is the wire form of `args`; the server copies nothing for observers |
| `Watermark` is a number per server | comparable and encodable; the module adds `serverId` |
| `Namespaces` beside `Snapshot` | production mode needs the counts every two seconds, not the sockets, and it takes no write lock |
| `Commands` instead of methods on `BroadcastOperator` | one accessor both detects and calls the capability |
| `CommandResult` instead of `BroadcastResult` | the count means applied, not enqueued |
| `LocalCommander` | an adapter that changed its own membership would bypass the socket lock and the boundary; `LocalSockets` is frozen |
| `Flush` | flow control for a sender faster than its client; it also tells the module that the CONNECT packet was written |
| `BroadcastOperator.SendPacket` | a typed event has a fixed number of arguments, `emit` any |
| `MemoryAdapter` | a factory that wraps `Options.Adapter`, as `Instrument` returns, can call the default |

### Hooks reused from stage 2.4

| Need | Source |
| --- | --- |
| `rawConnection`, sessions by transport | `engineio.Hooks.SessionOpen` |
| `rawDisconnection`, sessions by transport | `engineio.Hooks.SessionClose` |
| transport of a session, `socket_updated` with `transport` | `engineio.Hooks.UpgradeEnd` without an error; the module maps the SID to the sockets of each view, those that came with the snapshot and those that connected later |
| packet and byte counts | `engineio.Hooks.PacketRead` and `PacketWrite`, `PacketInfo.Bytes` of MESSAGE packets |
| `clientsCount` | `Server.Count` |

The module relies on two rules of ROADMAP 2.4: `PacketRead` and `PacketWrite` fire for every
packet, with the size of the payload without the packet type and before base64 in
`PacketInfo.Bytes` (2.4E); and the packets of a namespace in `socketio.Options.PreviewExclude`
have an empty `PacketInfo.Preview` in both directions (2.4S). `Instrument` adds the admin
namespace to that list, because its `session` event carries a credential.

The Socket.IO hooks do not suffice. `ConnectEnd` and `Disconnect` run outside the boundary,
the second only after the running handler returned, so they cannot be ordered against a
snapshot; `EventStart` and `MessageQueued` carry no arguments; no hook reports rooms or data.

### Extension by stage 5C

The cluster stage adds, without changing a declaration above:

- an optional adapter interface that carries a node's `Snapshot` and state changes, for which
  a watermark counts within one node and one process lifetime;
- an accessor from `Namespace` to its server, `Namespace.Server`, because an adapter factory
  receives only the namespace, while `Observe` and `Snapshot` belong to the server;
- an instance identity, chosen at random by each `Start`, which qualifies the watermarks
  between nodes. It is not the `serverId`, which survives a restart, and is not sent to the UI;
- `SocketCommander` in the Redis and NATS adapters, with `Published` set;
- a `SessionStore` over Redis.

## Module contrib/admin

Contract of 5L-B; everything here is declared. The module path is
`github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2`; it depends on the root module and
`golang.org/x/crypto/bcrypt`.

```go
package admin

// Instrument returns a copy of opts for one call of NewServer, with the hooks of the module
// chained after its own, its adapter factory wrapped and the admin namespace excluded from
// packet previews. It validates both arguments and starts nothing. Options that Instrument
// returned are not instrumented again: it returns an error for them.
func Instrument(opts socketio.Options, cfg Options) (socketio.Options, *Admin, error)

type Admin struct{ /* unexported */ }

// Start creates the admin namespace of srv and admits clients. It fails when NewServer did
// not build srv from the options that Instrument returned, or when an earlier call
// succeeded; after a failure it can be called again. ctx bounds the creation of the
// namespace. It also fails, each time, when a factory of the application around the returned
// one has built the namespace although the returned one failed.
func (a *Admin) Start(ctx context.Context, srv *socketio.Server) error

// Close ends the admin clients, rejects later ones and waits until no goroutine of the
// module remains. It is idempotent. Do not call it from RedactData, RedactArguments, a
// MarshalJSON method of socket data, or a hook or log handler of the server: it waits for them.
func (a *Admin) Close() error

type Mode int

const (
	ModeProduction Mode = iota
	ModeDevelopment
)

// Options configures the instrumentation. Zero selects the default of a field; a negative
// number is an error.
type Options struct {
	Namespace string // "/admin"; a name without a leading slash gets one
	ServerID  string // the host name; must differ between servers and survive a restart

	Authenticate AuthFunc // required unless DisableAuth is true
	DisableAuth  bool
	Sessions     SessionStore  // NewMemorySessionStore()
	SessionTTL   time.Duration // 24 h

	Mode           Mode          // ModeProduction
	AllowCommands  bool          // false: read-only
	CommandTimeout time.Duration // 5 s

	MaxDevelopmentClients int // 8
	MaxSockets            int // 1000 in the view of a development client, its own included
	QueueRecords          int // 8192 for each development client
	QueueBytes            int // 8 MiB for each development client
	MaxPayloadBytes       int // 64 KiB

	RedactNames     []string // nil: DefaultRedactNames(); an empty slice redacts none
	RedactData      func(namespace string, data json.RawMessage) json.RawMessage
	RedactArguments func(namespace, event string, args parser.Arguments) parser.Arguments
}

func DefaultRedactNames() []string

// AuthFunc reports whether the credentials are valid; neither is empty. It must take the same
// time for an unknown username as for a wrong password. ctx ends before
// socketio.Options.ConnectTimeout, and a result that comes after its end is a failure. An
// AuthFunc must return when ctx ends: until it returns it holds one of the CONNECT slots
// of its session (socketio.Options.MaxConcurrentConnects).
type AuthFunc func(ctx context.Context, username, password string) (bool, error)

// BasicAuth accepts one username with a bcrypt hash of its password. At most four checks of
// the returned AuthFunc run at once; the others wait and return when ctx ends. A check does
// not start bcrypt, which cannot be interrupted, when less than two seconds of ctx are
// left, or instead less than half of what ctx had at the call when that was below four seconds.
func BasicAuth(username string, bcryptHash []byte) (AuthFunc, error)

// SessionStore keeps login sessions. Implementations are safe for concurrent use and honour
// ctx. A session is unknown once ttl has passed since SaveSession. The text of an error is logged
// and must not have the session ID.
type SessionStore interface {
	SaveSession(ctx context.Context, id string, ttl time.Duration) error
	SessionExists(ctx context.Context, id string) (bool, error)
}

// MemorySessionStore is a SessionStore of this process. It keeps at most 10 000 sessions
// and drops those that expire first.
type MemorySessionStore struct{ /* unexported */ }

func NewMemorySessionStore() *MemorySessionStore

func (s *MemorySessionStore) SaveSession(ctx context.Context, id string, ttl time.Duration) error
func (s *MemorySessionStore) SessionExists(ctx context.Context, id string) (bool, error)

// Clear forgets every session. It ends no connection.
func (s *MemorySessionStore) Clear()
```

| Choice | Reason |
| --- | --- |
| `Instrument` before `NewServer`, `Start` after | hooks are fixed at `NewServer`, the session counters must see every session, and the admin namespace never exists without its check |
| `AllowCommands` and `ModeProduction` as zero values | the zero `Options` is read-only and sends no client data |
| `AuthFunc` | other user stores without a new option |
| the store gets the TTL and the plain session ID | expiry works in Redis; 5C can share the key format of a Node store |
| no `Delete` in `SessionStore` | the UI has no logout; an optional interface can add it |
| `RedactNames` beside two functions | the common case needs no JSON editing |
| no option for proxy headers | the address is for display and matches the UI's reference |
| `MaxSockets` and `MaxDevelopmentClients` | memory and the pause of a snapshot do not grow with the server or with the number of open pages |
| `Instrument` recognizes its factory by the function, with no list of servers in the process | a function value has no identity to compare, but its code address (`reflect.Value.Pointer`) is that of the module; nothing has to be released when a server ends |
| `BasicAuth` does not start a late bcrypt | an answer after `ConnectTimeout` is not `invalid credentials`, and the UI then opens no login dialog |

## Verification

Stage 5L-B adds these tests to those of its table in [ROADMAP.md](ROADMAP.md); all run under
`-race`.

| Subject | Stage | Test |
| --- | --- | --- |
| admission | B3 | `TestAdmission`: clients send CONNECT without credentials and a command while the application creates the namespace and `Start` runs: none is accepted and no command runs. The middleware of the module runs before one that the factory of the application registers, whose registration of `OnConnect` fails as a duplicate |
| factory | B3 | `TestFactoryRetry`: the factory of the application fails once and then succeeds: the first `Start` returns its error, the second admits clients, and no adapter stays open. The same for a factory of the application around that of the module, with a second server that is refused before and after. A `Start` whose context ended while the factory ran succeeds when it is called again. With a fallback to another adapter in the factory given to `Instrument`, `Start` succeeds; with it around the returned factory every `Start` fails and no client is admitted. `Namespace: "admin"` gives `/admin`. `TestInstrumentTwice`: `Instrument` on instrumented options returns an error; with a factory of the application between the two, `Server.Namespace` does |
| login | B3 | `TestLoginDeadline`: an `AuthFunc` that waits for its context is answered with `invalid credentials` one second before `ConnectTimeout`; one that ignores it keeps its slot, and the fifth CONNECT of its session waits. A login with an empty or missing password never reaches `Authenticate`. A `BasicAuth` check whose turn comes too late does not run bcrypt |
| statistics | B3 | `TestStatsTimer`, on a clock that the test controls: the `server_stats` that follows an admission has an empty `aggregatedEvents`; the next ones are two seconds apart, with none between them; a second client gets the same counts; none is sent after the last client left |
| boundary | B1, B4 | the last observer (B1, `TestObserverChurn`) or development client (B4, `TestClientChurn`) leaves and the first one arrives, repeatedly, while sockets connect, join, leave and end: no deadlock, no duplicate, no missed change. `TestObserverBoundary` stops a change while it runs: `Observe` and `stop` return after it. `TestObserverSnapshotRunning`: no change completes while a snapshot copies the rooms |
| pause | B1 | `BenchmarkServerSnapshot`: `Server.Snapshot(1000)` with 1000, 10 000 and 100 000 connected sockets of three rooms, reporting its duration and the longest `Join` meanwhile; the duration does not grow with the server |
| convergence | B4 | `TestDesignLoad`: the [design load](#design-load), whose sockets exceed `QueueRecords`: the synchronization completes without an overflow. A broadcast to all its sockets, while the events go on, gives each client the 999 `event_sent` of its view, no other event is lost and no queue overflows. `TestEventCopies`: an event is copied once for all queues, and an event of no view costs no allocation |
| overload | B4 | `TestOverload`: ten times the event rate, with the rate, the queue, the outbound budget in groups and the number of sockets scaled to a fortieth. The waits grow to 60 s and stay there while the load lasts, memory stays within the bounds, and the view is right after the load ends; 60 s after that synchronization an overflow waits 1 s again. The waits run on a clock that the test controls, `testing/synctest` or an unexported hook of the package; there is no exported option for it. `TestDelay` has the rule of the waits, `TestSynchronizationOverflow` overflows during two synchronizations |
| truncation | B4 | `TestTruncatedView`: more sockets than `MaxSockets`: live updates and transport upgrades only for the view, the own socket in it, the full counts in `server_stats`; `adminView` in every `all_sockets`, in a `socket_updated` at once for a new `state` and before the next `server_stats` for a new number, and `{}` for the socket of another admin. `TestFullMessage`: records that fit alone and not together in one `all_sockets` |
| limits | B4 | `TestCommandTimeout`: a command over more sockets than it can handle in `CommandTimeout` stops, what was applied is reported and one WARN record is written. `TestOmittedArguments`: arguments above `MaxPayloadBytes` arrive as `[name, "[omitted: N bytes]"]`. `TestLargeRecord`: a socket record above half of `MaxEventBytes` is sent without `headers`, `query`, `url` and `data`, and one that is still too large is left out |
| clients | B4 | `TestDevelopmentClients`: the client above `MaxDevelopmentClients` is refused with `too many admin clients`; the place of a lost connection is free once its session has ended. `TestStalledClient`: a client that stops reading during a write ends with `transport error` after `WriteTimeout`, one that only stops polling with `ping timeout`; no application socket waits for either |
| fixtures | B3, B4 | `TestFixtures`, [Comparison with the fixtures](#comparison-with-the-fixtures). B3: every step of `authentication` and `production-read-only`, without the `namespaces` of `server_stats`. B4: every step of all six scenarios, `namespaces` included. Without a fixture: in B3 every rejected option that does not concern development mode; in B4 the others, commands with wrong arguments and `AllowCommands` with an adapter without `SocketCommander` |
| browser | B5 | `make admin-browser`: the pinned UI in a headless Chrome, on an origin of its own. `TestLive`, `TestProduction`, `TestRestart` and `TestConvergence` each run with polling, with websocket and with the upgrade. The admin is the only client, then an application client connects and both namespaces can be selected; a truncated and a stale view, whose mark changes on the open page of the own socket; a second `all_sockets` on one connection, after which the lists are right; a restart with the default server ID and the same namespaces, after which the totals are those of one server; a refused client; page load before and after a restart |
| cost | B5 | `BenchmarkAdmin`: the same server workload without the module, with it and no admin client, and with an admin client in each mode. [CHANGELOG](../v2/CHANGELOG.md) has the numbers |
