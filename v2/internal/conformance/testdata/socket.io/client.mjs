// The client of one case: node client.mjs <url> <transports> <script>. It prints one JSON
// line for each event of a socket, {nsp, event}, and for each step that the script asks of
// the server, {call}. The README has what a script can use.
import { Manager } from "socket.io-client";

const [url, transports, script] = process.argv.slice(2);
const names = transports.split(",");
const manager = new Manager(url, {
  transports: names,
  reconnectionDelay: 10,
  reconnectionDelayMax: 10,
});
const sockets = new Set();
let recording = true;

const print = (line) => process.stdout.write(JSON.stringify(line) + "\n");
const next = (emitter, event) => new Promise((resolve) => emitter.once(event, resolve));
const connected = async (socket) => socket.connected || next(socket, "connect");

// socket returns the socket of a namespace and records its events from here on.
function socket(nsp, options) {
  const s = manager.socket(nsp, options);
  if (sockets.has(s)) return s;
  sockets.add(s);
  const record = (event) => recording && print({ nsp, event });
  s.on("connect", () => record("connect"));
  s.on("disconnect", (reason) => record(`disconnect ${reason}`));
  // An active socket connects again by itself, an inactive one has given up.
  s.on("connect_error", (e) => record(`connect_error ${e.message}${s.active ? " (active)" : ""}`));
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
// a line; nothing else arrives on stdin, whose end means that the test is gone. Only a call
// keeps the process alive.
async function call(step) {
  process.stdin.ref();
  const done = next(process.stdin, "data");
  print({ call: step });
  await done;
  process.stdin.unref();
}
process.stdin.on("end", () => process.exit(1)).resume().unref();

const AsyncFunction = (async () => {}).constructor;
await new AsyncFunction("socket", "manager", "next", "connected", "upgraded", "call", script)(
  socket, manager, next, connected, upgraded, call,
);

// A client whose sockets have all given up has closed its connection itself. It is left
// alone: another attempt would be recorded, and the process ends when nothing is left to do.
if ([...sockets].some((s) => s.active)) {
  await upgraded();
  recording = false;
  manager._close();
}
process.on("exit", (code) => {
  if (code === 0 && names.length > 1 && upgradeCount === 0) {
    console.error("the client has not upgraded");
    process.exitCode = 1;
  }
});
