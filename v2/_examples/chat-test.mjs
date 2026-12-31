// Tests the chat examples with socket.io-client 4: node chat-test.mjs <example>...
//
// Each example is built with the race detector and started in its directory on a free port. The clients
// use its page and its chat, one of them stays connected, and SIGTERM then has to end the example with
// status 0. Needs `npm ci` in this directory.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { io } from "socket.io-client-4";

// How long a step may take before it has failed. No step waits for it otherwise.
const DEADLINE_MS = 30_000;

// The arguments besides -addr, and the path of the page where it is not "/".
const flags = { "graceful-shutdown": ["-delay", "100ms"], pprof: ["-debug-addr", "127.0.0.1:0"] };
const pages = { gf: "/public/", "gin-cors": "/public/", "gin-gonic": "/public/" };

function within(promise, what) {
  let timer;
  const late = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`no ${what} within ${DEADLINE_MS} ms`)), DEADLINE_MS);
  });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

// Client has the events of a socket in the order of their arrival.
class Client {
  #events = [];
  #wake = () => {};

  constructor(url, transports) {
    this.socket = io(url, { transports, forceNew: true, reconnection: false });
    this.socket.onAny((name, data) => {
      this.#events.push([name, data]);
      this.#wake();
    });
    this.upgraded = new Promise((done) => this.socket.io.once("open", () => this.socket.io.engine.once("upgrade", done)));
  }

  connected() {
    const { socket } = this;
    return within(new Promise((done, failed) => socket.once("connect", done).once("connect_error", failed)), "connect");
  }

  async next() {
    while (this.#events.length === 0) await within(new Promise((done) => (this.#wake = done)), "event");
    return this.#events.shift();
  }

  // expect fails when the next event is another one, so also when an event came that nobody should get.
  async expect(name, data) {
    assert.deepEqual(await this.next(), [name, data]);
  }
}

async function connect(url, ...transports) {
  const client = new Client(url, transports);
  await client.connected();
  return client;
}

// chat returns a client that is still connected.
async function chat(url) {
  const alice = await connect(url, "polling", "websocket");
  await within(alice.upgraded, "upgrade");
  const bob = await connect(url, "websocket");
  const carol = await connect(url, "polling");

  // Without a user the payload has no username.
  carol.socket.emit("typing");
  for (const other of [alice, bob]) await other.expect("typing", {});

  alice.socket.emit("add user", "alice");
  await alice.expect("login", { numUsers: 1 });
  for (const other of [bob, carol]) await other.expect("user joined", { username: "alice", numUsers: 1 });
  bob.socket.emit("add user", "bob");
  await bob.expect("login", { numUsers: 2 });
  for (const other of [alice, carol]) await other.expect("user joined", { username: "bob", numUsers: 2 });

  // The second name of a user is ignored.
  alice.socket.emit("add user", "mallory");
  alice.socket.emit("typing");
  alice.socket.emit("stop typing");
  alice.socket.emit("new message", "hello");
  for (const other of [bob, carol]) {
    await other.expect("typing", { username: "alice" });
    await other.expect("stop typing", { username: "alice" });
    await other.expect("new message", { username: "alice", message: "hello" });
  }

  // An empty name is a user. The next event of alice shows too that she got no copy of her own.
  carol.socket.emit("add user", "");
  await carol.expect("login", { numUsers: 3 });
  for (const other of [alice, bob]) await other.expect("user joined", { username: "", numUsers: 3 });
  carol.socket.disconnect();
  for (const other of [alice, bob]) await other.expect("user left", { username: "", numUsers: 2 });

  // Many at a time: every login has another count, and the others hear of them in order.
  const guests = await Promise.all(Array.from({ length: 8 }, () => connect(url, "websocket")));
  for (const { socket } of guests) socket.emit("add user", "guest");
  for (let n = 3; n <= 10; n++) await alice.expect("user joined", { username: "guest", numUsers: n });
  const logins = await Promise.all(guests.map(async (guest) => {
    for (;;) {
      const [name, data] = await guest.next();
      if (name === "login") return data.numUsers;
    }
  }));
  assert.deepEqual(logins.sort((a, b) => a - b), [3, 4, 5, 6, 7, 8, 9, 10]);
  for (const { socket } of [...guests, bob]) socket.disconnect();
  const left = [];
  for (let n = 9; n >= 1; n--) {
    const [name, { username, numUsers }] = await alice.next();
    assert.deepEqual([name, numUsers], ["user left", n]);
    left.push(username);
  }
  assert.deepEqual(left.sort(), ["bob", ...Array(8).fill("guest")]);
  return alice;
}

async function test(directory, scratch) {
  const name = basename(directory);
  const binary = join(scratch, name);
  execFileSync("go", ["build", "-race", "-o", binary, "."], { cwd: directory, stdio: "inherit" });
  const server = spawn(binary, ["-addr", "127.0.0.1:0", ...(flags[name] ?? [])], { cwd: directory });
  const exited = once(server, "close"); // after its last output
  let log = "";
  server.stderr.on("data", (data) => (log += data));
  try {
    const listening = new Promise((done, failed) => {
      createInterface({ input: server.stdout }).on("line", (line) => {
        log += line + "\n";
        const url = /^Listening on (http:\S+)$/.exec(line)?.[1];
        if (url) done(url); // the first is that of the chat
      });
      exited.then(([status]) => failed(new Error(`the example ended with status ${status}`)));
    });
    const url = await within(listening, "address of the example");

    const page = await fetch(url + (pages[name] ?? "/"));
    assert.match(await page.text(), /<title>Socket\.IO Chat Example<\/title>/);

    const { socket } = await chat(url);
    const disconnected = once(socket, "disconnect");
    server.kill("SIGTERM");
    assert.equal((await within(disconnected, "disconnect"))[0], "transport close");
    assert.deepEqual(await within(exited, "end of the example"), [0, null]);
    assert.match(log, /chat: disconnected.* reason="client namespace disconnect"/);
    assert.match(log, /chat: disconnected.* reason="server shutting down"/);
  } catch (err) {
    process.stderr.write(log);
    throw err;
  } finally {
    server.kill("SIGKILL");
  }
}

const scratch = mkdtempSync(join(tmpdir(), "chat-test-"));
try {
  for (const example of process.argv.slice(2)) {
    console.log(`==> ${example} with socket.io-client 4`);
    await test(resolve(example), scratch);
  }
} catch (err) {
  console.error(err);
  process.exitCode = 1;
} finally {
  rmSync(scratch, { recursive: true, force: true });
}
process.exit();
