# Socket.IO v5 protocol test suite

`test-suite.js` is the official suite, unmodified, from
[`docs/socket.io-protocol/v5-test-suite`](https://github.com/socketio/socket.io/tree/867e75255e9fcc3b6a4626aeef80bb9c50ed17ae/docs/socket.io-protocol/v5-test-suite)
of `socketio/socket.io` at commit `867e752` (MIT, see `LICENSE`; SHA-256
`79d6cebaec1e367da5c441e67d4364686bc26937698f644194ddc9e34456dd11`). The copy in
`socketio/socket.io-protocol` is older. `TestSocketIOProtocol` runs it against
`socketio.Server`, from `v2/`:

```sh
make conformance-deps conformance
```

16 of its 32 tests are about Engine.IO and 16 about Socket.IO. The server of the test does what
the suite expects of the server under test: `/` and `/custom` send an event `auth` with the
credentials of the client, and send `message` back as `message-back` and `message-with-ack` in
its acknowledgement.

The suite needs the same modules as the
[Engine.IO suite](../engine.io/README.md), so it runs with those that `package-lock.json` there
pins and with the changes that are described there: `node-imports.js` imports the one of that
directory. `package.json` only makes the files ES modules.

"should close the connection if no handshake is received" expects that a client without a
CONNECT is closed. The client does not answer the PING, so what closes it here is the ping
timeout of 500 ms: the test does not prove a connect timeout, which the server does not have
(`docs/V2_PROTOCOL.md`).

To update, replace `test-suite.js`, this commit and hash, and the number of tests in
`socketio_test.go`, which fails when the suite reports another number.
