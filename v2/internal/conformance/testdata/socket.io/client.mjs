// The client of one case: node client.mjs <url> <transports> <script>. It prints one JSON
// line for each event of a socket, {nsp, event}, and for each step that the script asks of
// the server, {call, id}. The README has what a script can use.
import assert from "node:assert/strict";
import { createInterface } from "node:readline";
import { Manager } from "socket.io-client";

// After its script the client waits until no event has arrived for so long.
const QUIET_MS = 200;

const [url, transports, script] = process.argv.slice(2);
const names = transports.split(",");
const manager = new Manager(url, {
  transports: names,
  reconnectionDelay: 10,
  reconnectionDelayMax: 10,
});
const sockets = new Set();
let recording = true;
let quiet; // the timer of QUIET_MS

const print = (line) => process.stdout.write(JSON.stringify(line) + "\n");
const next = (emitter, event) => new Promise((resolve) => emitter.once(event, resolve));
const connected = async (socket) => socket.connected || next(socket, "connect");

// socket returns the socket of a namespace and records its events from here on.
function socket(nsp, options) {
  const s = manager.socket(nsp, options);
  if (sockets.has(s)) return s;
  sockets.add(s);
  const record = (event) => {
    if (recording) print({ nsp, event });
    quiet?.refresh();
  };
  s.on("connect", () => record("connect"));
  s.on("disconnect", (reason) => record(`disconnect ${reason}`));
  // An active socket connects again by itself, an inactive one has given up.
  s.on("connect_error", (e) => record(`connect_error ${e.message}${e.data ? " " + JSON.stringify(e.data) : ""}${s.active ? " (active)" : ""}`));
  s.onAny((...args) => record(`event ${JSON.stringify(args)}`));
  return s;
}

// The engine ends its upgrade with an event only. Every session of a client that upgrades
// is watched from its start.
const upgrades = new WeakMap();
let upgradeCount = 0;
const watch = () => {
  const { engine } = manager;
  upgrades.set(engine, next(engine, "upgrade").then(() => upgradeCount++));
};
manager.on("open", watch);

// upgraded waits until the session is open and, with an upgrade, on its last transport.
async function upgraded() {
  if (!upgrades.has(manager.engine)) await next(manager, "open");
  if (names.length > 1) await upgrades.get(manager.engine);
}

// call runs a step of the case on the server and waits for its end. The server answers with
// the id of the call in a line. The end of stdin means that the test is gone. Only a call
// keeps the process alive.
const calls = new Map();
let lastCall = 0;
function call(step) {
  process.stdin.ref();
  return new Promise((resolve) => {
    calls.set(++lastCall, resolve);
    print({ call: step, id: lastCall });
  });
}
createInterface({ input: process.stdin })
  .on("line", (id) => {
    calls.get(Number(id))();
    calls.delete(Number(id));
    if (calls.size === 0) process.stdin.unref();
  })
  .on("close", () => process.exit(1));
process.stdin.unref();

const AsyncFunction = (async () => {}).constructor;
await new AsyncFunction("socket", "manager", "next", "connected", "upgraded", "call", "assert", script)(
  socket, manager, next, connected, upgraded, call, assert,
);

// The client stays until the server has recorded what the case expects of it, and then until
// nothing has arrived for QUIET_MS: a packet that the server should not have sent is recorded
// if it is not later than that. A client whose sockets have all given up has closed its
// connection itself, and the process ends when nothing is left to do.
const active = () => [...sockets].some((s) => s.active);
await call("wait for the expected events of the server");
if (active()) await upgraded();
await new Promise((resolve) => (quiet = setTimeout(resolve, QUIET_MS)));
if (active()) {
  recording = false;
  manager._close();
}
process.on("exit", (code) => {
  if (code === 0 && names.length > 1 && upgradeCount === 0) {
    console.error("the client has not upgraded");
    process.exitCode = 1;
  }
});
