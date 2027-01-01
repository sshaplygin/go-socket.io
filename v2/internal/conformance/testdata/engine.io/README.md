# Engine.IO v4 protocol test suite

`test-suite.js` is the official suite, unmodified, from
[`docs/engine.io-protocol/v4-test-suite`](https://github.com/socketio/socket.io/tree/867e75255e9fcc3b6a4626aeef80bb9c50ed17ae/docs/engine.io-protocol/v4-test-suite)
of `socketio/socket.io` at commit `867e752` (MIT, see `LICENSE`; SHA-256
`3f4b32add9837659dcf48af0bb5b8b203b636784d856134046d85f391b15bc88`). The copy in
`socketio/engine.io-protocol` is older. `TestEngineIOProtocol` runs it against an echo server
on `engineio.Server`, from `v2/`:

```sh
make conformance-deps conformance
```

The [Socket.IO v5 suite](../socket.io-protocol/README.md) runs with the modules and the changes
of this directory, too.

`node-imports.js`, `reporter.cjs` and `package.json` are ours. They differ from the official ones as follows:

- The suites address `localhost:3000`; requests go to `ENGINE_IO_HOST`, a free port.
- A refused WebSocket handshake does not throw when the test has no `error` listener, as in a
  browser; any other error does. The Go server refuses a second WebSocket of an upgraded session with HTTP 400,
  where the Node server completes the handshake and closes the connection.
- The `CLOSE` that a suite sends together with a poll, on another TCP connection, leaves
  55 ms later: the test expects the poll to arrive first.
- A request that a suite sends after `UPGRADE`, on another TCP connection, leaves once the server has
  answered a ping frame sent behind `UPGRADE`, which it reads only after it has switched the session:
  the test expects the session to be on the websocket. It leaves after 400 ms without that answer.
- A request that a suite sends after the cancellation of a poll leaves 55 ms later: the server sees
  the cancellation on another TCP connection, and the test expects the session to have ended.
- The waits of 5 ms that the suites give the server to see a poll are 55 ms.
- The test of the ping timeout polls 550 ms after the handshake, not 500: after 500 ms, `pingInterval`
  plus `pingTimeout`, the session ends in the same millisecond, on the Node server too.
- Two tests of each suite may run up to six times, because their outcome depends on time the server
  does not control: the poll after the ping timeout, and that `CLOSE`, which can overtake the poll on
  a loaded machine in spite of the 55 ms. The output has a `retry` line with
  the error of each failed attempt. Every other test runs once.
- What these waits let through: a green run does not show a switch of an upgrade that is up to
  400 ms late, a session that outlives its ping timeout by up to 50 ms, or a cancelled poll that ends
  its session up to 55 ms late. A retried test also passes when one attempt of several fails, so a
  `retry` line in the output of a run deserves a look. The tests of `v2/engineio` hold these times
  exactly, on a clock of their own.
- The echo server queues the messages of a `POST` before the server answers it, and sends the queue
  with `WriteBatch` in the response to one poll, as the Socket.IO server does. The tests with
  several packets expect them in one body.
- mocha is 11.7.5: the official mocha 9 does not start on Node 26. The versions are exact.

To update, replace `test-suite.js`, this commit and hash, and the number of tests in
`engineio_test.go`, which fails when the suite reports another number.
