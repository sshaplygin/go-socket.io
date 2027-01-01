// The reference server of one case: node server.mjs <script> [options of the Server in JSON]. It
// prints its port, {port}, and one JSON line for each event, {nsp, socket, event}, in the words of
// the Go server of node_test.go. It ends with its stdin.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { Server } from "socket.io";

const print = (line) => process.stdout.write(JSON.stringify(line) + "\n");
const http = createServer();
const io = new Server(http, JSON.parse(process.argv[3] || "{}"));

// of returns io.of(name). A RegExp gets one parent namespace, where each io.of(regexp) makes another.
const parents = new Map();
function of(name) {
  if (!(name instanceof RegExp)) return io.of(name);
  if (!parents.has(String(name))) parents.set(String(name), io.of(name));
  return parents.get(String(name));
}

// use registers a middleware, which rejects with the message or the Error it returns. Node gives
// {} to the middleware of a client that sent no credentials, where Go gives nil.
function use(name, middleware) {
  of(name).use(async (socket, next) => {
    const { auth } = socket.handshake;
    print({ nsp: socket.nsp.name, socket: socket.id, event: ["middleware", ...(Object.keys(auth).length ? [JSON.stringify(auth)] : [])].join(" ") });
    const rejection = await middleware(auth);
    next(typeof rejection === "string" && rejection ? new Error(rejection) : rejection || undefined);
  });
}

// track registers the callbacks that record the sockets of the namespaces. A name can be a RegExp, also
// for use.
function track(...names) {
  for (const name of names) {
    of(name).on("connection", (socket) => {
      print({ nsp: socket.nsp.name, socket: socket.id, event: "connect" });
      socket.on("disconnect", (reason) => print({ nsp: socket.nsp.name, socket: socket.id, event: `disconnect ${reason}` }));
    });
  }
}

new Function("io", "use", "track", "assert", process.argv[2])(io, use, track, assert);
http.listen(0, "127.0.0.1", () => print({ port: http.address().port }));
// A client that leaves while the server closes its polling session leaves a timer of 30 s behind.
process.stdin.on("end", () => io.close(() => process.exit())).resume();
