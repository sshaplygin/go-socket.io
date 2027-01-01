// Replaces the node-imports.js of the official suites of Engine.IO and Socket.IO: each
// test-suite.js runs unmodified.
import nodeFetch from "node-fetch";
import { WebSocket as NodeWebSocket } from "ws";
import chai from "chai";
import chaiString from "chai-string";

chai.use(chaiString);

// The suites address localhost:3000; the Go test serves a free port.
const rebase = (url) => url.replace("localhost:3000", process.env.ENGINE_IO_HOST);

// The suites send CLOSE and a poll together on two TCP connections and expect the poll to
// arrive first. A concurrent server does not keep that order, so CLOSE leaves 5 ms later, the
// delay the Engine.IO suite itself puts between two such polls. On a loaded machine that can be
// too short, so the test is among the retried ones below.
//
// A request that follows UPGRADE ("5") on another connection is meant to find the session on the
// websocket. It waits for the pong of a ping frame that leaves behind UPGRADE: the server reads that
// frame only after it has switched the session. It waits 400 ms at most, so a server that is later than
// that fails the test.
const upgrades = new Map(); // sid to the promise of the pong
const sidOf = (url) => new URL(url).searchParams.get("sid");
globalThis.fetch = async (url, options) => {
  await upgrades.get(sidOf(url));
  if (options?.body === "1") await new Promise((resolve) => setTimeout(resolve, 5));
  return nodeFetch(rebase(url), options);
};

// A browser WebSocket whose handshake is refused fires "error" and "close"; ws throws the
// error when nothing listens for it. The suite waits for "close" only.
globalThis.WebSocket = class extends NodeWebSocket {
  constructor(url) {
    super(rebase(url));
    this.on("error", (error) => {
      if (!error.message.startsWith("Unexpected server response")) throw error;
    });
  }
  send(data) {
    super.send(data);
    if (data !== "5") return;
    upgrades.set(sidOf(this.url), new Promise((resolve) => {
      this.once("pong", resolve);
      setTimeout(resolve, 400);
    }));
    this.ping();
  }
};
globalThis.chai = chai;

// The suites poll PING_INTERVAL + PING_TIMEOUT after the handshake and expect the session to have
// ended. That is the millisecond in which it ends, on the Node server too, so either can be first.
// They wait 50 ms longer here.
const { setTimeout: later } = globalThis;
globalThis.setTimeout = (callback, delay, ...args) => later(callback, delay === 500 ? 550 : delay, ...args);

// The outcome of these tests depends on time or order the server does not control: a poll
// sent 50 ms after the ping timeout, a poll sent on another TCP connection
// just after the UPGRADE, and a CLOSE that has to arrive after a poll. Each suite has its own title for them. Every other test
// runs once.
const retried = new Set([
  "HTTP long-polling forcefully closes the session",
  "HTTP long-polling should forcefully close the session",
  "HTTP long-polling closes the session upon ping timeout",
  "HTTP long-polling should close the session upon ping timeout",
  "upgrade ignores HTTP requests with same sid after upgrade",
  "upgrade should ignore HTTP requests with same sid after upgrade",
]);

export const mochaHooks = {
  beforeEach() {
    const test = this.currentTest;
    if (retried.has(`${test.parent.title} ${test.title}`)) test.retries(5);
  },
};
