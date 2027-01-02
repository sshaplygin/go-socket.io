// Tests the chat examples with socket.io-client 4: node chat-test.mjs <example>...
//
// Each example is built with the race detector and started in its directory on a free port. The clients
// use its page and its chat. Two stay connected, one of them over polling with a message that it has not
// fetched. SIGTERM then has to end the example with status 0, after that message is fetched. Each example
// then runs once more, with a client that never fetches its message: SIGTERM has to end it with status 0
// and a warning. Needs `npm ci` in this directory.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";
import { io } from "socket.io-client-4";
import { Page } from "./page.mjs";
import { SilentClient } from "./polling.mjs";

// How long a step may take before it has failed. No step waits for it otherwise.
const DEADLINE_MS = 30_000;

// The time between SIGTERM and the shutdown of graceful-shutdown.
const DELAY_MS = 3_000;

// How long the shutdown of an example waits for a client that does not fetch its messages.
const DRAIN_MS = 10_000;

// The arguments besides -addr, the path of the page where it is not "/", and the check of what else an
// example shows, whose result, a function too, is called after SIGTERM. alice is a client that is connected.
const flags = { "graceful-shutdown": ["-delay", `${DELAY_MS}ms`], pprof: ["-debug-addr", "127.0.0.1:0"] };
const pages = { chat: "/upstream/", gf: "/public/", "gin-cors": "/public/", "gin-gonic": "/public/" };
const extras = { chat: rooms, "graceful-shutdown": notReady, pprof: profiles };

function within(promise, what, ms = DEADLINE_MS) {
  let timer;
  const late = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`no ${what} within ${ms} ms`)), ms);
  });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

// Client has the events of a socket in the order of their arrival.
class Client {
  #events = [];
  #wake = () => {};

  constructor(url, transports, auth) {
    this.socket = io(url, { transports, auth, forceNew: true, reconnection: false });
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

// notReady checks that the example is ready until SIGTERM, and that its shutdown comes DELAY_MS later or
// more. stillServing has what the example does meanwhile.
async function notReady({ url }) {
  assert.equal((await fetch(url + "/ready")).status, 200);
  return async (start, disconnected) => {
    await within(disconnected, "disconnect");
    const served = performance.now() - start;
    assert.ok(served >= DELAY_MS, `the shutdown came ${served} ms after SIGTERM`);
  };
}

// rooms uses the namespace /chat of the example chat: the events, the error-first answers and the images
// that its page relies on.
async function rooms({ url }) {
  const user = async (nickname, ...transports) => {
    const client = new Client(url + "/chat", transports, { nickname });
    await client.connected();
    return client;
  };
  // The answer is (err, result). emitWithAck resolves with err only, as no answer here is a PlainAck.
  const ask = ({ socket }, name, data) => within(
    new Promise((done) => socket.emit(name, data, (err, result) => done([err, result]))), `answer to ${name}`);

  await assert.rejects(user("", "websocket"), { message: "a nickname of 1 to 32 characters is required", data: { code: "invalid" } });
  const dave = await user("dave", "polling");
  const erin = await user("erin", "websocket");
  const [d, e] = [dave, erin].map(({ socket }, i) => ({ id: socket.id, nickname: ["dave", "erin"][i] }));
  assert.deepEqual(await ask(dave, "join", "lobby"), [null, undefined]);
  await dave.expect("history", { room: "lobby", members: [d], messages: [] });
  const data = Buffer.from("89504e470d0a1a0a00ff", "hex");
  const [err, { id, time }] = await ask(dave, "message", { room: "lobby", text: "look", image: { name: "dot.png", data } });
  assert.equal(err, null);
  const image = { name: "dot.png", type: "image/png", size: data.length };
  await ask(erin, "join", "lobby");
  await erin.expect("history", { room: "lobby", members: [d, e], messages: [{ id, time, room: "lobby", from: d, text: "look", image }] });
  await dave.expect("presence", { room: "lobby", user: e, online: true });
  erin.socket.emit("typing", { room: "lobby", active: true });
  await dave.expect("typing", { room: "lobby", user: e, active: true });
  const [, sent] = await ask(erin, "direct", { to: d.id, text: "", image: { data } });
  await dave.expect("direct", { ...sent, from: e, text: "", image: { type: "image/png", size: data.length, data } });
  const [refusal] = await ask(erin, "message", { room: "other", text: "x" });
  assert.equal(refusal.code, "not_a_member");
  erin.socket.disconnect();
  await dave.expect("presence", { room: "lobby", user: e, online: false });
  dave.socket.disconnect();
  await page({ url });
}

// page checks what the page of the example chat shows of a room that its user leaves, where erin types.
async function page({ url }) {
  const erin = new Client(url + "/chat", ["websocket"], { nickname: "erin" });
  await erin.connected();
  const user = { id: erin.socket.id, nickname: "erin" };
  await within(new Promise((done) => erin.socket.emit("join", "lobby", done)), "answer to join");
  const dave = await Page.open(url, io);
  const shows = async (id, text) => {
    for (const end = performance.now() + DEADLINE_MS; !dave.text(id).includes(text); await sleep(5)) {
      assert.ok(performance.now() < end, `the page has no "${text}", but "${dave.text(id)}"`);
    }
  };
  dave.join("dave", "lobby");
  await shows("messages", "you are in lobby");
  assert.deepEqual(dave.entries("users"), ["dave (you)", "erin"]);
  erin.socket.emit("typing", { room: "lobby", active: true });
  await shows("typing", "erin is typing");

  dave.join("dave", "other");
  await shows("messages", "you are in other");
  const other = () => {
    assert.equal(dave.text("typing"), "");
    assert.deepEqual(dave.entries("users"), ["dave (you)"]);
    assert.deepEqual(dave.entries("to"), ["everyone"]);
    assert.doesNotMatch(dave.text("messages"), /erin/);
  };
  other();
  // Events of the old room that were on their way when the page left it.
  dave.receive("typing", { room: "lobby", user, active: true });
  dave.receive("presence", { room: "lobby", user, online: true });
  dave.receive("message", { room: "lobby", from: user, text: "late", time: new Date().toJSON() });
  other();

  // After a refusal the user is in no room.
  dave.join("dave", "lobby");
  await shows("messages", "you are in lobby");
  dave.join("dave", "   ");
  await shows("messages", "not in");
  assert.deepEqual(dave.entries("users"), []);
  assert.deepEqual(dave.entries("to"), ["everyone"]);
  dave.socket.disconnect();
  erin.socket.disconnect();
}

// stillServing checks that graceful-shutdown is not ready after SIGTERM and serves its clients all the same.
// The delay is longer than the test, which ends the example itself, so no pause of this process or of the
// example lets the shutdown begin before the checks.
async function stillServing(directory, binary) {
  const { server, until, log } = start(directory, binary, ["-delay", "1h"]);
  try {
    const [, url] = await until(/^Listening on (http:\S+)$/m);
    const alice = await connect(url, "websocket");
    server.kill("SIGTERM");
    await until(/graceful-shutdown: not ready/);
    assert.equal((await fetch(url + "/ready")).status, 503);
    assert.equal(await within(alice.socket.emitWithAck("typing"), "acknowledgement after SIGTERM"), null);
    await connect(url, "polling"); // a new client too
  } catch (err) {
    process.stderr.write(log());
    throw err;
  } finally {
    server.kill("SIGKILL");
  }
}

// discards checks the end of an example with a client over polling that is gone and has a message in its
// queue. The shutdown waits DRAIN_MS for it, and the example then ends with status 0 and a warning.
async function discards(directory, binary) {
  const name = basename(directory);
  const { server, exited, until, log } = start(directory, binary, flags[name] ?? []);
  try {
    const [, url] = await until(/^Listening on (http:\S+)$/m);
    await SilentClient.connect(url);
    const alice = await connect(url, "websocket");
    // The acknowledgement comes after the message is queued for all others.
    assert.equal(await within(alice.socket.emitWithAck("new message", "lost"), "acknowledgement"), null);
    server.kill("SIGTERM");
    assert.deepEqual(await within(exited, `end of ${name}`, DRAIN_MS + DELAY_MS + DEADLINE_MS), [0, null]);
    assert.match(log(), /shutdown: messages were discarded/);
  } catch (err) {
    process.stderr.write(log());
    throw err;
  } finally {
    server.kill("SIGKILL");
  }
}

// The examples that were started. A test that fails while others run ends these too.
const started = [];

// start runs the binary of an example in its directory on a free port. until waits until the output
// matches the pattern, and log returns the output.
function start(directory, binary, args) {
  const server = spawn(binary, ["-addr", "127.0.0.1:0", ...args], { cwd: directory });
  started.push(server);
  const exited = once(server, "close"); // after its last output
  let log = "";
  const more = new Set();
  for (const output of [server.stdout, server.stderr]) {
    createInterface({ input: output }).on("line", (line) => {
      log += line + "\n";
      for (const check of more) check();
    });
  }
  const until = (pattern) => within(new Promise((done, failed) => {
    const check = () => {
      const found = pattern.exec(log);
      if (found) {
        more.delete(check);
        done(found);
      }
    };
    more.add(check);
    check();
    exited.then(([status]) => failed(new Error(`the example ended with status ${status}`)));
  }), `output ${pattern}`);
  return { server, exited, until, log: () => log };
}

// profiles checks that the profiles are on the second address and not on that of the chat.
async function profiles({ url, until }) {
  const [, debug] = await until(/^Listening on http:.*\nListening on (http:\S+)$/m);
  await Promise.all(["", "cmdline", "profile?seconds=1", "symbol", "trace?seconds=1"].map(async (name) => {
    const profile = await fetch(`${debug}/debug/pprof/${name}`);
    assert.equal(profile.status, 200, name);
    assert.notEqual((await profile.arrayBuffer()).byteLength, 0, name);
  }));
  assert.equal((await fetch(url + "/debug/pprof/")).status, 404);
}

async function test(directory, binary) {
  const name = basename(directory);
  const { server, exited, until, log } = start(directory, binary, flags[name] ?? []);
  try {
    const [, url] = await until(/^Listening on (http:\S+)$/m); // the first is that of the chat

    const page = await fetch(url + (pages[name] ?? "/"));
    assert.match(await page.text(), /<title>Socket\.IO Chat Example<\/title>/);

    const alice = await chat(url);
    const silent = await SilentClient.connect(url);
    // The acknowledgement comes after the message is queued for all others.
    assert.equal(await within(alice.socket.emitWithAck("new message", "last"), "acknowledgement"), null);
    const signalled = await extras[name]?.({ url, alice, until });
    const disconnected = once(alice.socket, "disconnect");
    const start = performance.now();
    server.kill("SIGTERM");
    await signalled?.(start, disconnected);
    assert.equal((await within(disconnected, "disconnect"))[0], "transport close");
    // The shutdown has begun, and HTTP has to serve until the message is fetched.
    const last = JSON.stringify(["new message", { username: "alice", message: "last" }]);
    assert.equal((await within(silent.poll(), "answer to the last poll"))[0], `42${last}`);
    assert.deepEqual(await within(exited, "end of the example"), [0, null]);
    assert.match(log(), /chat: disconnected.* reason="client namespace disconnect"/);
    assert.match(log(), /chat: disconnected.* reason="server shutting down"/);
    assert.doesNotMatch(log(), /messages were discarded/);
  } catch (err) {
    process.stderr.write(log());
    throw err;
  } finally {
    server.kill("SIGKILL");
  }
}

const scratch = mkdtempSync(join(tmpdir(), "chat-test-"));
try {
  const examples = process.argv.slice(2).map((example) => [resolve(example), join(scratch, basename(example))]);
  for (const [directory, binary] of examples) {
    console.log(`==> ${basename(directory)} with socket.io-client 4`);
    execFileSync("go", ["build", "-race", "-o", binary, "."], { cwd: directory, stdio: "inherit" });
    await test(directory, binary);
    if (basename(directory) === "graceful-shutdown") await stillServing(directory, binary);
  }
  // At the same time, because each of them waits DRAIN_MS.
  console.log("==> the shutdown with a client that is gone");
  await Promise.all(examples.map(([directory, binary]) => discards(directory, binary)));
} catch (err) {
  console.error(err);
  process.exitCode = 1;
} finally {
  for (const server of started) server.kill("SIGKILL");
  rmSync(scratch, { recursive: true, force: true });
}
process.exit();
