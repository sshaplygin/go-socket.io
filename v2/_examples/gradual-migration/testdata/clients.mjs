// The clients of TestGradualMigration: node clients.mjs <url>. Status 0 means that every check passed.
import assert from "node:assert/strict";
import io2 from "socket.io-client-2";
import { io as io4 } from "socket.io-client-4";
import { SilentClient } from "../../polling.mjs";

const url = process.argv[2];
const clients = [];
for (const [server, version, io] of [["v1", "2.5.0", io2], ["v2", "4", io4]]) {
  for (const transports of [["polling"], ["websocket"], ["polling", "websocket"]]) {
    const socket = io(url, { transports, forceNew: true, reconnection: false });
    const client = { name: `${version} ${transports.join("+")}`, server, transports, socket, received: [] };
    clients.push(client);
    socket.on("message", (message) => {
      client.received.push(message);
      client.wake?.();
    });
    client.ready = new Promise((ready, failed) => {
      socket.on("connect_error", failed);
      // The connection has its session by now, and with two transports an upgrade that runs.
      socket.on("connect", () => {
        const { engine } = socket.io;
        if (engine.transport.name === transports.at(-1)) ready();
        else engine.once("upgrade", ready);
      });
    });
  }
}

const say = (client, text) => new Promise((done) => client.socket.emit("message", text, done));

async function until(client, condition) {
  while (!condition()) await new Promise((wake) => (client.wake = wake));
}

for (const client of clients) {
  await client.ready;
  assert.equal(client.socket.io.engine.transport.name, client.transports.at(-1), client.name);
}

// Every client gets the acknowledgement of the server for its version, with the count of both.
await Promise.all(clients.map(async (client) => {
  assert.deepEqual(await say(client, client.name), { server: client.server, online: clients.length }, client.name);
}));

// The message sent last arrives last on each connection, so a second copy of another one would be there by
// now. The one after it shows the same for that message.
await say(clients[0], "last");
await say(clients[3], "end");
for (const client of clients) {
  await until(client, () => client.received.at(-1)?.text === "end");
  const texts = client.received.map((message) => message.text);
  assert.deepEqual(texts.slice(0, -2).sort(), clients.map((c) => c.name).sort(), client.name);
  assert.deepEqual(texts.slice(-2), ["last", "end"], client.name);
}
console.log(`${clients.length} clients got each of ${clients.length + 2} messages once`);

const status = await (await fetch(url + "/status")).json();
assert.deepEqual(status, { v1: 3, v2: 3, online: 6 });

// This client has not fetched its message when the shutdown begins, which the end of another one shows. HTTP
// has to serve until it is fetched.
const silent = await SilentClient.connect(url);
await say(clients[0], "unread");
const ends = clients.map((client) => new Promise((done) => client.socket.on("disconnect", done)));
console.log("waiting for the shutdown");
await Promise.race(ends);
assert.match((await silent.poll())[0], /^42\["message",\{.*"text":"unread"\}\]$/);
for (const [i, end] of ends.entries()) console.log(`${clients[i].name}: ${await end}`);
process.exit();
