//go:build browsertest

// Package browsertest has the tests of contrib/admin with the official Admin UI in a headless
// Chrome: docs/ADMIN_UI.md, Verification. `make admin-browser` in v2 runs them. The UI is that of the
// npm package which testdata/package-lock.json pins; it is served unchanged, from an origin of its own.
package browsertest

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	admin "github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// networks are the ways of the UI and of the application to the server.
var networks = []struct {
	name    string
	server  []string
	wsOnly  bool
	options string // of the clients of the application
	at      string // the transport in the end
}{
	{"polling", []string{"polling"}, false, `{}`, "polling"},
	{"websocket", nil, true, `{transports: ["websocket"]}`, "websocket"},
	{"upgrade", nil, false, `{}`, "websocket"},
}

// TestLogin has every way to the namespace of the admin: wrong and right credentials, the session
// after a page load, and a server that has forgotten it.
func TestLogin(t *testing.T) {
	s := newSite(t, admin.Options{Mode: admin.ModeDevelopment})
	u := s.ui(t, chromium.profile(t))
	u.submit(username, "wrong", false)
	u.refused("Invalid credentials")
	u.shot("refused")
	u.submit("", "", false)
	u.refused("Invalid credentials")
	u.login(false)
	if !s.log.has("admin: login ", "by=credentials") {
		t.Error("no record of a login with credentials")
	}

	u.reload()
	u.connected()
	if !s.log.has("admin: login ", "by=session") {
		t.Error("the page load did not use the session")
	}
	session := u.text(`localStorage.session_id`)
	if s.log.has(session) || s.log.has(password) {
		t.Error("a record has the session ID or the password")
	}

	// After a page load the UI has only the session ID, which a restarted server does not know.
	s.stop()
	s.start()
	u.refused("Invalid credentials")
	u.login(false)
	u.converges()
}

// TestLive follows two namespaces, rooms, events, data and every command on the pages of the UI.
func TestLive(t *testing.T) {
	for _, n := range networks {
		t.Run(n.name, func(t *testing.T) {
			s := newSite(t, admin.Options{Mode: admin.ModeDevelopment, AllowCommands: true}, n.server...)
			u := s.ui(t, chromium.profile(t))
			u.login(n.wsOnly)
			u.converges()

			// The admin is the only client: its namespace is selected.
			u.visit("/sockets/")
			u.wait("the own socket", `!!`+row(u.own()))

			app := s.application(t, chromium.profile(t))
			alice := app.connect("alice", "/", n.options)
			order := app.connect("order", "/orders", n.options) // on the session of alice
			s.settled(n.at)
			u.converges()
			u.namespace("/")
			u.wait("alice", `!!`+row(alice))
			u.shot("sockets")
			u.namespace("/orders")
			u.wait("the order", `!!`+row(order)+` && !`+row(alice))
			u.namespace("/")

			second := s.application(t, chromium.profile(t))
			bob := second.connect("bob", "/", n.options)
			app.do(`alice.emit("join", "blue"); 0`)
			second.do(`bob.emit("join", "blue"); 0`)
			s.eventually("two sockets in the room", func() bool { return len(members(t, s, "blue")) == 2 })
			u.converges()
			u.visit("/rooms/")
			u.wait("the room with two sockets", row("blue")+`?.textContent.includes("2")`)
			u.shot("rooms")

			// Events with their arguments, a binary one and one to a room among them.
			app.do(`alice.emit("say", {room: "blue", text: "hello"}); alice.emit("file", new Uint8Array([1, 2, 254])); 0`)
			const events = store + `.main.selectedNamespace.events`
			u.wait("the events", events+`.filter((e) => e.eventName === "said" && e.args[0].text === "hello").length === 2 && `+
				events+`.some((e) => e.eventName === "file")`)
			var file []int
			u.read(`Array.from(new Uint8Array(`+events+`.find((e) => e.eventName === "file").args[0]))`, &file)
			if fmt.Sprint(file) != "[1 2 254]" {
				t.Errorf("the binary argument is %v", file)
			}
			u.visit("/events/")
			u.wait("the binary event on the page", `!!`+row("file"))
			u.do(row("say") + `.querySelector("button").click()`)
			u.wait("the arguments of an event", `document.querySelector("main").innerText.includes("hello")`)
			u.shot("events")

			// The page of one socket follows it.
			u.visit("/n/%2F/sockets/" + bob)
			u.wait("the page of bob", `document.querySelector("main pre")?.innerText.includes('"bob"')`)
			second.do(`bob.emit("rename", "robert"); 0`)
			u.wait("the new data", `document.querySelector("main pre").innerText.includes('"robert"')`)

			// The commands for one socket.
			u.do(`(() => {
				const input = document.querySelector("main .v-autocomplete input");
				input.focus(); input.value = "vip"; input.dispatchEvent(new Event("input"));
			})()`)
			u.click("", iconJoin)
			s.eventually("bob in the room", func() bool { return fmt.Sprint(members(t, s, "vip")) == fmt.Sprint([]string{bob}) })
			u.wait("the room on the page", `!!`+row("vip"))
			u.shot("socket")
			u.command("/n/%2F/sockets/"+bob, "vip", iconLeave)
			s.eventually("bob not in the room", func() bool { return len(members(t, s, "vip")) == 0 })
			u.wait("no room on the page", `!`+row("vip"))
			u.converges()
			u.command("/sockets/", bob, iconDisconnect)
			second.wait("bob disconnected", `!bob.connected`)
			u.wait("no bob", `!`+row(bob))
			u.converges()

			// The commands for a room.
			second.do(`bob.connect(); 0`)
			second.wait("bob again", `bob.connected`)
			second.do(`bob.emit("join", "blue"); 0`)
			s.eventually("two sockets in the room again", func() bool { return len(members(t, s, "blue")) == 2 })
			u.visit("/rooms/")
			u.wait("the room again", row("blue")+`?.textContent.includes("2")`)
			u.command("/rooms/", "blue", iconLeave)
			s.eventually("an empty room", func() bool { return len(members(t, s, "blue")) == 0 })
			u.wait("no room", `!`+row("blue"))
			app.do(`alice.emit("join", "red"); 0`)
			u.wait("the red room", `!!`+row("red"))
			u.command("/rooms/", "red", iconDisconnect)
			app.wait("alice disconnected", `!alice.connected`)
			if app.text(`String(order.connected)`) != "true" {
				t.Error("the command ended the session")
			}
			u.converges()

			// The command for a client ends its session.
			u.visit("/clients/")
			var client string
			u.read(store+`.main.clients.find((c) => c.sockets.some((s) => s.id === `+js(order)+`)).id`, &client)
			app.do(`window.reasons = []; order.on("disconnect", (reason) => reasons.push(reason)); 0`)
			u.shot("clients")
			u.command("/clients/", client, iconDisconnect)
			app.wait("the end of the session", `reasons.length > 0`)
			u.wait("no client", `!`+row(client))

			second.close()
			s.eventually("two sessions or less", func() bool { return s.srv.Count() <= 2 })
			u.converges()
			u.visit("/servers/")
			u.wait("the server", `!!`+row("Healthy"))
			u.shot("servers")
			u.visit("/")
			totals(u)
			u.shot("dashboard")
		})
	}
}

// members returns the IDs of the sockets of "/" in a room.
func members(t *testing.T, s *site, room socketio.Room) []string {
	t.Helper()
	n, err := s.srv.Namespace(bg, "/")
	if err != nil {
		t.Fatal(err)
	}
	ids, err := n.Sockets(bg, room)
	if err != nil {
		t.Fatal(err)
	}
	var list []string
	for _, id := range ids {
		list = append(list, string(id))
	}
	return list
}

// totals waits until the dashboard has one server with the numbers of the server.
func totals(u ui) {
	u.t.Helper()
	u.wait("one server", store+`.servers.servers.length === 1`)
	u.site.eventually("the counts of the server", func() bool {
		var got []socketio.NamespaceInfo
		var clients int
		u.read(`Object.entries(document.getElementById("app").__vue__.$store.getters["servers/namespaces"])
			.map(([, n]) => ({Name: n.name, Sockets: n.socketsCount}))`, &got)
		u.read(store+`.servers.servers[0].clientsCount`, &clients)
		return clients == u.site.srv.Count() && js(got) == js(u.site.srv.Namespaces())
	})
}

// TestTransportUpgrade shows a client on polling, and on websocket after its upgrade.
func TestTransportUpgrade(t *testing.T) {
	s := newSite(t, admin.Options{Mode: admin.ModeDevelopment})
	release := s.holdUpgrades()
	defer release()
	app := s.application(t, chromium.profile(t))
	first := app.connect("first", "/", `{}`) // before the UI, so that it comes with the snapshot
	u := s.ui(t, chromium.profile(t))
	u.login(true)
	u.visit("/sockets/")
	u.namespace("/")
	second := app.connect("second", "/", `{forceNew: true}`)
	for _, id := range []string{first, second} {
		u.wait("polling", row(id)+`?.textContent.includes("HTTP long-polling")`)
	}
	u.visit("/n/%2F/sockets/" + second)
	u.wait("polling on the page of the socket", `document.querySelector("main").innerText.includes("HTTP long-polling")`)
	release()
	u.wait("websocket on the page of the socket", `document.querySelector("main").innerText.includes("WebSocket")`)
	u.visit("/sockets/")
	for _, id := range []string{first, second} {
		u.wait("websocket", row(id)+`?.textContent.includes("WebSocket")`)
	}
	u.converges()
}

// TestProduction has no page for sockets and no button, and the server tells nothing about clients.
func TestProduction(t *testing.T) {
	for _, n := range networks {
		t.Run(n.name, func(t *testing.T) {
			s := newSite(t, admin.Options{AllowCommands: true}, n.server...)
			u := s.ui(t, chromium.profile(t))
			u.login(n.wsOnly)
			app := s.application(t, chromium.profile(t))
			app.connect("alice", "/", n.options)
			totals(u)
			u.wait("the connection in the statistics", store+`.main.aggregatedEvents.some((e) => e.type === "rawConnection")`)
			var namespaces, links int
			u.read(store+`.main.namespaces.length`, &namespaces)
			u.read(`document.querySelectorAll(".v-navigation-drawer a").length`, &links)
			if namespaces != 0 || links != 2 { // the dashboard and the servers
				t.Errorf("the UI has %d namespaces and %d pages", namespaces, links)
			}
			u.shot("dashboard")
			app.close()
			s.eventually("the end of the client", func() bool { return s.srv.Count() == 1 })
			u.wait("the end of the connection in the statistics", store+`.main.aggregatedEvents.some((e) => e.type === "rawDisconnection")`)
			totals(u)
		})
	}
}

// TestReadOnly has a UI without buttons and a client of its own that sends the commands anyway.
func TestReadOnly(t *testing.T) {
	s := newSite(t, admin.Options{Mode: admin.ModeDevelopment})
	app := s.application(t, chromium.profile(t))
	alice := app.connect("alice", "/", `{}`)
	u := s.ui(t, chromium.profile(t))
	u.login(false)
	u.visit("/sockets/")
	u.namespace("/")
	u.wait("alice", `!!`+row(alice))
	var buttons int
	u.read(`document.querySelectorAll("main tbody button").length`, &buttons)
	if buttons != 0 {
		t.Errorf("%d buttons", buttons)
	}
	u.shot("sockets")

	app.do(`window.stranger = io("/admin", {forceNew: true, reconnection: false});
		stranger.on("connect_error", (err) => { window.refusal = err.message; }); 0`)
	app.wait("the refusal", `window.refusal === "invalid credentials"`)
	app.do(fmt.Sprintf(`window.rogue = io("/admin", {forceNew: true, auth: {username: %s, password: %s}});
		rogue.emit("join", "/", "vip", %s); rogue.emit("emit", "/", null, "news"); rogue.emit("_disconnect", "/", true); 0`,
		js(username), js(password), js(alice)))
	for _, command := range []string{"join", "emit", "_disconnect"} {
		s.eventually("a refused "+command, func() bool {
			return s.log.has("admin: command ignored", "command="+command, "reason=read-only")
		})
	}
	if len(members(t, s, "vip")) != 0 || app.text(`String(alice.connected)`) != "true" {
		t.Error("a command was applied")
	}
	u.converges()
}

// TestRedaction looks for secrets of a client on the pages of the UI.
func TestRedaction(t *testing.T) {
	s := newSite(t, admin.Options{
		Mode: admin.ModeDevelopment,
		RedactData: func(_ string, data json.RawMessage) json.RawMessage {
			return json.RawMessage(strings.ReplaceAll(string(data), "s3cret", "***"))
		},
		RedactArguments: func(_, event string, args parser.Arguments) parser.Arguments {
			if event == "rename" {
				args.Values = []json.RawMessage{json.RawMessage(`"***"`)}
			}
			return args
		},
	})
	u := s.ui(t, chromium.profile(t))
	u.login(false)
	app := s.application(t, chromium.profile(t))
	app.do(`document.cookie = "id=s3cret"; 0`)
	id := app.connect("bob", "/", `{query: {token: "s3cret", color: "blue"}, extraHeaders: {Authorization: "s3cret", "X-Api-Key": "s3cret"}}`)
	app.do(`bob.emit("rename", "s3cret"); 0`)
	u.wait("the event", store+`.main.namespaces.some((n) => n.events.some((e) => e.eventName === "rename"))`)
	u.data(id, "***")
	u.visit("/n/%2F/sockets/" + id)
	u.wait("the page of bob", `document.querySelector("main").innerText.includes("[redacted]") && document.querySelector("main").innerText.includes("blue")`)
	u.shot("socket")
	if got := u.text(`JSON.stringify(` + store + `.main.namespaces) + document.body.innerText`); strings.Contains(got, "s3cret") || strings.Contains(got, "authorization") {
		t.Errorf("a secret in %s", got)
	}
}

// data waits until the data of a socket has text.
func (u ui) data(id, text string) {
	u.t.Helper()
	u.wait("the data "+text, `JSON.stringify(`+store+`.main.namespaces.find((n) => n.name === "/").sockets.find((s) => s.id === `+js(id)+`).data).includes(`+js(text)+`)`)
}

// marks collects the states of adminView that the open page of the own socket shows.
const marks = `(() => {
	const app = document.getElementById("app").__vue__;
	window.marks = [];
	const look = () => {
		const state = JSON.parse(document.querySelector("main pre").innerText).adminView.state;
		if (marks[marks.length - 1] !== state) marks.push(state);
	};
	look();
	app.$store.subscribe(() => app.$nextTick(look));
})()`

// mark reads adminView on the page of the own socket.
func (u ui) mark(want string) {
	u.t.Helper()
	u.wait("the mark "+want, `JSON.stringify(JSON.parse(document.querySelector("main pre")?.innerText ?? "{}").adminView) === `+js(want))
}

// TestTruncatedView has more clients than the view of the UI holds.
func TestTruncatedView(t *testing.T) {
	s := newSite(t, admin.Options{Mode: admin.ModeDevelopment, MaxSockets: 4})
	u := s.ui(t, chromium.profile(t))
	u.login(false)
	app := s.application(t, chromium.profile(t))
	for _, name := range []string{"a", "b", "c"} {
		app.connect(name, "/", `{forceNew: true}`)
	}
	own := "/n/%2Fadmin/sockets/" + u.own()
	u.visit(own)
	u.mark(`{"state":"complete","shown":4,"connected":4,"dropped":0}`)
	u.do(marks)
	app.connect("d", "/", `{forceNew: true}`)
	u.mark(`{"state":"truncated","shown":4,"connected":5,"dropped":0}`)
	u.shot("socket")
	if got := u.text(`marks.join()`); got != "complete,truncated" {
		t.Errorf("the marks on the page: %s", got)
	}
	totals(u) // has every socket
	u.visit("/sockets/")
	u.namespace("/")
	u.wait("three rows", `document.querySelectorAll("main tbody tr").length === 3`)
	u.shot("sockets")

	u.reload() // the snapshot is truncated, too
	u.connected()
	u.visit("/n/%2Fadmin/sockets/" + u.own())
	u.mark(`{"state":"truncated","shown":4,"connected":5,"dropped":0}`)
}

// TestStaleView overflows the queue of the UI and changes the server before the next all_sockets.
func TestStaleView(t *testing.T) {
	hold := make(chan struct{})
	s := newSite(t, admin.Options{
		Mode: admin.ModeDevelopment, QueueRecords: 8,
		RedactArguments: func(_, event string, args parser.Arguments) parser.Arguments {
			if event == "file" {
				<-hold // the worker of the UI
			}
			return args
		},
	})
	u := s.ui(t, chromium.profile(t))
	u.login(false)
	app := s.application(t, chromium.profile(t))
	app.connect("a", "/", `{}`)
	app.connect("b", "/", `{forceNew: true}`)
	app.do(`a.emit("join", "blue"); 0`)
	u.converges()
	own := u.own()
	u.visit("/n/%2Fadmin/sockets/" + own)
	u.mark(`{"state":"complete","shown":3,"connected":3,"dropped":0}`)
	u.do(marks)

	app.do(`a.emit("file", new Uint8Array(1)); for (let i = 0; i < 20; i++) a.emit("rename", "a" + i); 0`)
	s.eventually("the last event", func() bool {
		return strings.Contains(js(s.state().Sockets), "a19")
	})
	app.do(`b.disconnect(); a.emit("leave", "blue"); a.emit("join", "red"); 0`)
	app.connect("c", "/", `{forceNew: true}`)
	s.eventually("the red room", func() bool { return len(members(t, s, "red")) == 1 })
	close(hold)

	u.wait("the stale mark", `marks.join() === "complete,stale"`)
	u.shot("socket")
	u.converges()
	if !s.log.has("admin: queue overflow", "delay=1s") {
		t.Error("no record of the overflow")
	}
	// The page that was open keeps the socket of the earlier list.
	if got := u.text(`JSON.parse(document.querySelector("main pre").innerText).adminView.state`); got != "stale" {
		t.Errorf("the open page has the mark %s", got)
	}
	u.visit("/sockets/")
	u.visit("/n/%2Fadmin/sockets/" + own)
	u.wait("the mark of the new list", `JSON.parse(document.querySelector("main pre")?.innerText ?? "{}").adminView?.state === "complete"`)
	app.do(`c.emit("join", "green"); 0`) // and live again
	s.eventually("the green room", func() bool { return len(members(t, s, "green")) == 1 })
	u.converges()
}

// TestRestart restarts the server under a UI that logged in with the form.
func TestRestart(t *testing.T) {
	for _, n := range networks {
		t.Run(n.name, func(t *testing.T) {
			s := newSite(t, admin.Options{Mode: admin.ModeDevelopment}, n.server...)
			app := s.application(t, chromium.profile(t))
			app.connect("alice", "/", n.options)
			u := s.ui(t, chromium.profile(t))
			u.login(n.wsOnly)
			u.converges()
			totals(u)

			s.stop()
			u.wait("no connection", `!`+store+`.connection.connected && document.body.innerText.toLowerCase().includes("disconnected")`)
			u.shot("disconnected")
			s.start()
			u.connected()
			app.wait("alice again", `alice.connected`)
			u.converges()
			totals(u) // those of one server
		})
	}
}

// TestRefusedClient has a UI above MaxDevelopmentClients.
func TestRefusedClient(t *testing.T) {
	s := newSite(t, admin.Options{Mode: admin.ModeDevelopment, MaxDevelopmentClients: 1})
	first := s.ui(t, chromium.profile(t))
	first.login(false)
	second := s.ui(t, chromium.profile(t))
	second.submit(username, password, false)
	second.refused("Error: too many admin clients")
	second.shot("dialog")
	first.close()
	s.eventually("a free place", func() bool { return s.srv.Namespaces()[1].Sockets == 0 })
	second.login(false)
}

// churn connects clients, moves them between rooms and disconnects them until running is false. A
// few stay, no more than Chrome has connections to one server for.
const churn = `(() => {
	const pick = (n) => Math.floor(Math.random() * n), kept = [];
	window.running = true; window.rounds = 0;
	const once = (c) => new Promise((done) => c.connected ? done() : c.once("connect", done));
	window.churn = (async () => {
		while (running) {
			const c = io(["/", "/orders"][pick(2)], {forceNew: true, auth: {user: "u" + rounds}, reconnectionDelay: 50, reconnectionDelayMax: 100, ...%s});
			kept.push(c);
			await once(c);
			for (let i = 0; i < 4; i++) kept[pick(kept.length)].emit(["join", "leave"][pick(2)], "r" + pick(3));
			if (kept.length > 3) kept.splice(pick(kept.length), 1)[0].disconnect();
			rounds++;
		}
	})();
})()`

// TestConvergence logs in, loads the page again and loses the connection while clients come, go and
// change rooms. Afterwards the lists of the UI are those of the server.
func TestConvergence(t *testing.T) {
	for _, n := range networks {
		t.Run(n.name, func(t *testing.T) {
			s := newSite(t, admin.Options{Mode: admin.ModeDevelopment}, n.server...)
			s.heartbeat = 2 * time.Second // ends the sessions of polling clients that drop has cut off
			s.stop()
			s.start()
			app := s.application(t, chromium.profile(t))
			app.do(fmt.Sprintf(churn, n.options))
			progress := func() {
				t.Helper()
				var now int
				app.read(`rounds`, &now)
				app.wait("more clients", fmt.Sprintf(`rounds > %d`, now+15))
			}
			progress()
			u := s.ui(t, chromium.profile(t))
			u.login(n.wsOnly)
			progress()
			for range 3 {
				u.reload()
				u.connected()
				progress()
			}
			for range 2 {
				u.do(`window.lost = 0; document.getElementById("app").__vue__.$store.subscribe((m) => { if (m.type === "connection/disconnect") lost++; }); 0`)
				s.eventually("a lost connection", func() bool {
					s.drop() // between two polls the UI does not notice it
					return u.text(`String(lost > 0)`) == "true"
				})
				u.connected()
				progress()
			}
			app.do(`running = false; churn`)
			u.converges()
			totals(u)
		})
	}
}
