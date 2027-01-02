# Node oracle for the Socket.IO v5 codec

`verify.mjs` checks the codec in `parser/` against the official
[`socket.io-parser@4.2.8`](https://www.npmjs.com/package/socket.io-parser/v/4.2.8), pinned with
its dependency hashes in `package-lock.json`. It drives the real Node `Encoder` and
`Decoder` (protocol version asserted to be 5) and a Go bridge, `main.go`, that calls
`parser.Encode` and `parser.Decode`:

- fifteen Node-origin messages (auth, namespaces, Unicode, numeric event names, ACK
  success and error arrays, IDs zero and 2^53-1, nested binary values, empty buffers,
  binary ACKs, an event of 100 elements) are decoded and re-encoded by Go and must equal
  Node's bytes, then decode again in Node to the same value;
- three Go-origin packets are decoded by Node and compared with Node's encoding;
- fifteen malformed messages must be rejected by both; four are accepted by Node and
  rejected by Go on purpose, and five are accepted by Go and rejected by Node, each with
  the error that is expected of it (an event and an acknowledgement of 101 elements, and
  messages with attachments: one of 102 levels, one of 101 levels whose deepest array
  holds `1`, and one whose placeholder is level 102), as described in the
  [v2 codec deviations](../../../../docs/V2_PROTOCOL.md#implemented-in-v2-socketio-protocol-v5-wire-codec);
  six cover the byte, attachment-count and depth limits;
- four messages with attachments at the depth limit of Node are accepted by both, by Go
  with `MaxDepth` 101: 100 levels around a `1`, and 101 levels whose deepest array is empty
  or holds only `0`, `null`, `false` and `""`, or whose deepest object is a placeholder;
- four CONNECT and DISCONNECT packets whose namespace ends without a comma give the same
  namespace in both.

CI does not run it: it needs Node and npm. Run it from `v2/`, the directory of the v2 module,
after a change to the wire format:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix parser/testdata/oracle
npm test --prefix parser/testdata/oracle
```

`node_modules/` is ignored. `go test ./parser` builds and runs the bridge once
(`TestOracleBridge`) so it cannot rot unnoticed.
