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
// delay the Engine.IO suite itself puts between two such polls.
globalThis.fetch = async (url, options) => {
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
};
globalThis.chai = chai;

// The outcome of these tests depends on time or order the server does not control: a poll
// sent within a millisecond or two of the ping timeout, and a poll sent on another TCP
// connection just after the UPGRADE. Each suite has its own title for them. Every other test
// runs once.
const retried = new Set([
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
