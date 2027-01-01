// A client over polling that polls only when the test says so: what the server sends to it waits meanwhile.
import assert from "node:assert/strict";

export class SilentClient {
  #url;

  // connect joins the namespace "/" of the server at url.
  static async connect(url) {
    const client = new SilentClient();
    client.#url = `${url}/socket.io/?EIO=4&transport=polling`;
    const [open] = await client.poll();
    client.#url += `&sid=${JSON.parse(open.slice(1)).sid}`;
    const answer = await fetch(client.#url, { method: "POST", body: "40" });
    assert.equal(await answer.text(), "ok");
    assert.match((await client.poll())[0], /^40\{/);
    return client;
  }

  // poll returns the packets of one answer.
  async poll() {
    const answer = await fetch(this.#url);
    const body = await answer.text();
    assert.equal(answer.status, 200, body);
    return body.split("\x1e");
  }
}
