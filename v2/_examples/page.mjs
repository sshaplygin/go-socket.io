// The page of the example chat without a browser: its script runs on objects that have what it uses of a
// document. It shows what the page shows, and nothing of the layout.
import assert from "node:assert/strict";
import { runInNewContext } from "node:vm";

class Element {
  value = "";
  children = [];
  #text = "";
  #listeners = {};
  get textContent() { return this.#text + this.children.map((child) => child.textContent ?? child).join(""); }
  set textContent(text) { [this.#text, this.children] = [text, []]; }
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  addEventListener(name, listener) { this.#listeners[name] = listener; }
  dispatch(name) { return this.#listeners[name]({ target: this, preventDefault() {} }); }
  scrollIntoView() {}
}

export class Page {
  #elements = new Map();

  // open loads the page at url. io is that of socket.io-client; socket is the last result.
  static async open(url, io) {
    const page = new Page();
    const html = await (await fetch(url)).text();
    for (const [, id, value = ""] of html.matchAll(/ id="(\w+)"(?:[^>]* value="(\w*)")?/g)) {
      page.#elements.set(id, Object.assign(new Element(), { value }));
    }
    const [, script] = /<script>(.*)<\/script>/s.exec(html) ?? assert.fail("no script");
    runInNewContext(script, {
      document: { createElement: () => new Element(), getElementById: (id) => page.element(id) },
      Option: function (text, value) { return Object.assign(new Element(), { textContent: text, value }); },
      io: (path, options) => (page.socket = io(url + path, { ...options, forceNew: true })),
      setTimeout, clearTimeout,
    });
    return page;
  }

  element(id) { return this.#elements.get(id) ?? assert.fail(`no element ${id}`); }

  // join submits the form with the name of the room.
  join(nickname, room) {
    this.element("nickname").value = nickname;
    this.element("room").value = room;
    this.element("login").dispatch("submit");
  }

  text(id) { return this.element(id).textContent; }

  // entries has the items of a list.
  entries(id) { return this.element(id).children.map((item) => item.textContent); }

  // receive runs the listener of the page as an event of the server does.
  receive(name, data) { for (const listener of this.socket.listeners(name)) listener(data); }
}
