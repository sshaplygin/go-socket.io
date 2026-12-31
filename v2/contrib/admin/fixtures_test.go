package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

type fixture struct {
	Instrument struct {
		Mode          string
		Readonly      bool
		ServerID      string
		NamespaceName string
		Auth          json.RawMessage // false, or an object
	}
	StatsInterval int
	Steps         []struct {
		Step           string
		Sent, Received []fixturePacket
	}
}

type fixturePacket struct {
	Type        string
	NSP         string
	Data        json.RawMessage
	Attachments [][]byte
}

// loadFixture reads the scenario called name.
func loadFixture(t *testing.T, name string) (f fixture) {
	t.Helper()
	raw, err := os.ReadFile("testdata/" + name + ".json")
	if err == nil {
		err = json.Unmarshal(raw, &f)
	}
	for _, step := range f.Steps {
		for _, packets := range [][]fixturePacket{step.Sent, step.Received} {
			for i := range packets {
				var text bytes.Buffer
				if len(packets[i].Data) > 0 {
					err = errors.Join(err, json.Compact(&text, packets[i].Data))
				}
				packets[i].Data = text.Bytes() // as on the wire
			}
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// relabel returns text with the IDs of labels replaced by their labels, or the other way round.
func relabel(text string, labels map[string]string, back bool) string {
	for id, label := range labels {
		if back {
			id, label = label, id
		}
		text = strings.ReplaceAll(text, id, label)
	}
	return text
}

// stats returns the argument of a server_stats, or nil for another packet.
func (f fixturePacket) stats(t *testing.T) map[string]any {
	t.Helper()
	var args []json.RawMessage
	if f.Type != "EVENT" || json.Unmarshal(f.Data, &args) != nil || string(args[0]) != `"server_stats"` {
		return nil
	}
	var stats map[string]any
	if err := json.Unmarshal(args[1], &stats); err != nil || len(args) != 2 {
		t.Fatalf("server_stats %s: %v", f.Data, err)
	}
	return stats
}

// scenario runs one fixture against a server.
type scenario struct {
	t       *testing.T
	fixture fixture
	begun   time.Time
	nsp     string // of the admin clients

	srv     *socketio.Server
	net     *network
	clients []*app
	admin   *app   // the admin client of the last CONNECT
	own     string // the label of its socket
	taken   int    // the number of its packets that were compared
	first   *app   // the first admin client that was admitted
	counted int    // the number of its packets whose counts were added
	admins  int    // that were admitted

	labels  map[string]string // of the fixture, by the ID that Go has in its place
	actions map[string]func() // what a step does beside its packets, by its title

	members map[string]*member // the application clients by the name of the fixture
	last    *socketio.Socket   // that has connected to a namespace of the application

	admitted int // the first step with an admin client, or -1
	before   int // the messages of the clients before that step

	since map[string]int // the counts since the last step with server_stats
	out   int            // packetsOut from the first admission on
}

// TestFixtures runs the steps of the fixtures and compares the packets that the admin client
// gets as docs/ADMIN_UI.md, Comparison with the fixtures, says.
func TestFixtures(t *testing.T) {
	for _, name := range []string{
		"authentication", "production-read-only", "production", "no-authentication", "development-read-only", "development",
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { runFixture(t, name) })
		})
	}
}

func runFixture(t *testing.T, name string) {
	c := &scenario{
		t: t, begun: time.Now(), nsp: "/admin", admitted: -1,
		labels: make(map[string]string), members: make(map[string]*member), since: make(map[string]int),
	}
	c.fixture = loadFixture(t, name)
	f := c.fixture
	if time.Duration(f.StatsInterval)*time.Millisecond != statsInterval {
		t.Fatalf("the fixture has an interval of %d ms", f.StatsInterval)
	}
	cfg := Options{Authenticate: basic(t), ServerID: f.Instrument.ServerID, AllowCommands: !f.Instrument.Readonly}
	if f.Instrument.Mode != "production" { // the default of the instrumentation is development
		cfg.Mode = ModeDevelopment
	}
	if string(f.Instrument.Auth) == "false" {
		cfg.Authenticate, cfg.DisableAuth = nil, true
	}
	if f.Instrument.NamespaceName != "" {
		c.nsp, cfg.Namespace = f.Instrument.NamespaceName, f.Instrument.NamespaceName
	}
	if cfg.ServerID == "" {
		cfg.ServerID = defaultServerID
	}
	srv, a, log := start(t, socketio.Options{}, cfg)
	defer func() { _ = a.Close() }() // releases the default server ID
	c.srv, c.net = srv, serve(t, srv)
	c.create("/")

	var records []string
	command := func(name, target, room, filter string, sockets int) {
		records = append(records, fmt.Sprintf("INFO admin: command sid command=%s target=%s room=%s filter=%s sockets=%d", name, target, room, filter, sockets))
	}
	const webID = "sio-web-------------"
	switch name {
	case "production-read-only", "development-read-only": // the client is there before the first step
		web := c.enter("web", "/", nil)
		defer func() {
			if got := web.app.messages(); len(got) != 1 || !web.socket.Connected() || !slices.Equal(web.socket.Rooms(), []socketio.Room{socketio.Room(web.socket.ID())}) {
				t.Errorf("after the commands: the client got %v, connected %v, rooms %v", got, web.socket.Connected(), web.socket.Rooms())
			}
		}()
		for _, command := range []string{"join", "leave", "emit", "_disconnect"} {
			records = append(records, "DEBUG admin: command ignored sid command="+command+" reason=read-only")
		}
	case "production":
		c.actions = map[string]func(){
			"a client connects, joins a room, sets data and emits": func() {
				web := c.enter("web", "/", nil)
				socketio.SetData(web.socket, map[string]string{"user": "alice"})
				if err := web.socket.Join("red"); err != nil {
					t.Error(err)
				}
				c.emit(web, "hello")
				web.app.send(`2["hello"]`)
			},
			"commands: join, emit to the room and leave": func() {
				web := c.members["web"]
				if got := web.app.messages(); got[len(got)-1] != `2["notice","text"]` || len(web.socket.Rooms()) != 2 {
					t.Errorf("the client got %v and is in %v", got, web.socket.Rooms())
				}
			},
			"command: disconnect one socket": func() {
				web := c.members["web"]
				if got := web.app.messages(); got[len(got)-1] != "1" || web.socket.Connected() {
					t.Errorf("the client got %v, connected %v", got, web.socket.Connected())
				}
				web.app.close() // as socket.io-client, whose only socket this was
			},
		}
		command("join", "/", "green", webID, 1)
		command("emit", "/", "", "green", 1)
		command("leave", "/", "green", webID, 1)
		command("_disconnect", "/", "", webID, 1)
	case "development":
		c.actions = c.development()
	}
	for i := range f.Steps {
		c.step(i)
	}
	if c.admitted < 0 {
		t.Fatal("no admin client was admitted")
	}
	if len(c.actions) != 0 {
		t.Errorf("no step for the actions %v", slices.Collect(maps.Keys(c.actions)))
	}
	var commands []string
	for _, line := range log.take() {
		if strings.Contains(line, "command") {
			commands = append(commands, relabel(line, c.labels, false))
		}
		if strings.Contains(line, "overflow") || strings.Contains(line, "truncated") {
			t.Errorf("record %s", line)
		}
	}
	if name != "development" { // TestCommandSteps has the records of its commands
		equal(t, commands, records)
	}
}

// development returns what the steps of development.json do beside their packets, as
// testdata/record.mjs has it.
func (c *scenario) development() map[string]func() {
	c.create("/chat")
	chat, err := c.srv.Namespace(bg, "/chat")
	if err == nil {
		err = chat.Use(func(_ context.Context, s *socketio.Socket, _ json.RawMessage) error {
			socketio.SetData(s, map[string]string{"role": "member"})
			return nil
		})
	}
	root, rootErr := c.srv.Namespace(bg, "/")
	if err := errors.Join(err, rootErr); err != nil {
		c.t.Fatal(err)
	}
	web := func() *member { return c.members["web"] }
	join := func(name string, rooms ...socketio.Room) {
		c.t.Helper()
		if err := c.members[name].socket.Join(rooms...); err != nil {
			c.t.Error(err)
		}
	}
	client := func(name string) func() { return func() { c.enter(name, "/", nil) } }
	leave := func(names ...string) func() { // as socket.io-client, whose only socket has ended
		return func() {
			for _, name := range names {
				c.members[name].app.close()
			}
		}
	}
	broadcast := func(text string, rooms ...socketio.Room) func() {
		return func() {
			if _, err := root.To(rooms...).SendPacket(bg, event(c.t, "news", parser.Arguments{Values: []json.RawMessage{quote(text)}})); err != nil {
				c.t.Error(err)
			}
		}
	}
	const binary = `{"_placeholder":true,"num":0},{"nested":{"_placeholder":true,"num":1}}`
	bytes := [][]byte{{1, 2, 3}, {4}}
	return map[string]func(){
		"a WebSocket client connects": func() {
			c.enter("web", "/", c.net.connectWith(c.t, "?room=a%2Cb&user=web&token=secret", http.Header{
				"Authorization": {"Bearer secret"}, "Cookie": {"session=secret"}, "X-Forwarded-For": {"203.0.113.7"},
			}))
		},
		"the session connects to a second namespace": func() { c.enter("chat", "/chat", web().app) },
		"a client connects with polling and upgrades": func() {
			c.net.upgrade(c.enter("poll", "/", c.net.poll(c.t)).app)
		},
		"a polling client connects":   func() { c.enter("stay", "/", c.net.poll(c.t)) },
		"a socket joins two rooms":    func() { join("web", "red", "blue") },
		"a socket joins a room again": func() { join("web", "red") },
		"a socket leaves a room": func() {
			if err := web().socket.Leave("blue"); err != nil {
				c.t.Error(err)
			}
		},
		"the server sets data": func() {
			socketio.SetData(web().socket, json.RawMessage(`{"user":{"name":"alice","tags":["x"]}}`))
		},
		"the server changes a member of data": func() {
			socketio.SetData(web().socket, json.RawMessage(`{"user":{"name":"bob","tags":["x"]}}`))
		},
		"a second socket joins a room":             func() { join("poll", "red") },
		"the client emits":                         func() { web().app.send(`2["hello",1,"2",{"three":[3]},null]`) },
		"the client emits without arguments":       func() { web().app.send(`2["ping"]`) },
		"the client emits with an acknowledgement": func() { web().app.send(`20["ask","q"]`) },
		"the client emits binary arguments":        func() { web().app.send(`52-["upload",`+binary+`,"end"]`, bytes...) },
		"the client emits in the second namespace": func() { web().app.send(`2/chat,["message","hi"]`) },
		"the server emits": func() {
			c.emit(web(), "hello", "1", `"2"`, `{"at":`+string(quote(timeText(time.Now())))+`}`)
		},
		"the server emits with an acknowledgement": func() {
			ctx, cancel := context.WithCancel(bg)
			go func() {
				_, _ = web().socket.RequestAck(ctx, event(c.t, "ask", parser.Arguments{Values: []json.RawMessage{quote("q")}}))
			}()
			synctest.Wait()
			cancel()
		},
		"the server emits binary arguments": func() {
			p := parser.Packet{Type: parser.Event, Data: json.RawMessage(`["file",` + binary + `]`), Attachments: bytes}
			if err := web().socket.SendPacket(bg, p); err != nil {
				c.t.Error(err)
			}
		},
		"the server broadcasts to a room":              broadcast("red only", "red"),
		"the server broadcasts to every socket":        broadcast("all"),
		"command: disconnect one socket":               leave("poll"),
		"command: disconnect the client of one socket": leave("web"),
		"a client connects through a proxy": func() {
			c.enter("last", "/", c.net.connectWith(c.t, "", http.Header{"Cf-Connecting-Ip": {"198.51.100.9"}, "X-Forwarded-For": {"203.0.113.7"}}))
		},
		"the client disconnects from the namespace": func() { c.members["last"].app.send("1"); leave("last")() },
		"a client connects to lose its transport":   client("lost"),
		"the transport closes":                      leave("lost"),
		"two clients connect and join a room": func() {
			for _, name := range []string{"one", "two"} {
				c.enter(name, "/", nil)
				join(name, "group")
			}
		},
		"a client connects outside the room":           client("three"),
		"command: disconnect the sockets of a room":    leave("one", "two"),
		"command: disconnect without a filter":         leave("stay", "three"),
		"a namespace is created and a client connects": func() { c.create("/late"); c.enter("late", "/late", nil) },
		"a polling client connects again":              func() { c.enter("again", "/", c.net.poll(c.t)) },
	}
}

// event returns the EVENT name with args.
func event(t *testing.T, name string, args parser.Arguments) parser.Packet {
	t.Helper()
	p, err := parser.EventPacket("", nil, name, args)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// emit sends an event to m.
func (c *scenario) emit(m *member, name string, args ...string) {
	c.t.Helper()
	var values parser.Arguments
	for _, a := range args {
		values.Values = append(values.Values, json.RawMessage(a))
	}
	if err := m.socket.SendPacket(bg, event(c.t, name, values)); err != nil {
		c.t.Error(err)
	}
}

// create creates a namespace of the application.
func (c *scenario) create(name string) {
	c.t.Helper()
	nsp, err := c.srv.Namespace(bg, name)
	if err == nil {
		err = nsp.OnConnect(func(_ context.Context, s *socketio.Socket) error { c.last = s; return nil })
	}
	if err != nil {
		c.t.Fatal(err)
	}
}

// enter connects the application client called name in the fixture to nsp, over a new websocket
// connection when on is nil.
func (c *scenario) enter(name, nsp string, on *app) *member {
	c.t.Helper()
	if on == nil {
		on = c.net.connect(c.t)
	}
	c.keep(on)
	label := func(prefix string, n int) string { return (prefix + name + strings.Repeat("-", 20))[:n] }
	if id := clientID(on.sid); c.labels[id] == "" { // the session has the name of its first socket
		c.labels[id] = label("eio-", 12)
	}
	if nsp == "/" {
		on.send("0")
	} else {
		on.send("0" + nsp + ",")
	}
	m := &member{nsp: nsp, app: on, socket: c.last}
	c.members[name] = m
	c.labels[string(c.last.ID())] = label("sio-", 20)
	return m
}

// keep adds a to the clients whose messages are counted.
func (c *scenario) keep(a *app) *app {
	if !slices.Contains(c.clients, a) {
		c.clients = append(c.clients, a)
	}
	return a
}

// messages returns the number of Socket.IO messages that all clients have received.
func (c *scenario) messages() (n int) {
	for _, a := range c.clients {
		n += len(a.messages())
	}
	return n
}

func (c *scenario) step(i int) {
	t, step := c.t, c.fixture.Steps[i]
	t.Helper()
	time.Sleep(time.Second) // as the recorder
	was := c.messages()
	var want []fixturePacket
	var wantStats map[string]any
	admission := false
	for _, r := range step.Received {
		var ack struct{ SID string }
		switch s := r.stats(t); {
		case s != nil:
			wantStats = s
		case r.Type == "CONNECT": // Go sends nothing before it
			if err := json.Unmarshal(r.Data, &ack); err != nil {
				t.Fatal(err)
			}
			admission, c.own = true, ack.SID
			want = slices.Insert(want, 0, r)
		default:
			want = append(want, r)
		}
	}

	for _, sent := range step.Sent {
		text := relabel(string(sent.Data), c.labels, true)
		switch n := len(sent.Attachments); {
		case sent.Type == "CONNECT":
			c.admin, c.taken = c.keep(c.net.connect(t)), 0
			c.admin.send("0" + sent.NSP + "," + text)
		case n > 0:
			c.admin.send(fmt.Sprintf("5%d-%s,%s", n, sent.NSP, text), sent.Attachments...)
		default:
			c.admin.send("2" + sent.NSP + "," + text)
		}
	}
	if act := c.actions[step.Step]; act != nil {
		act()
		delete(c.actions, step.Step)
	}
	if wantStats != nil {
		time.Sleep(statsInterval) // everything of the steps before is counted by then
	}
	if admission {
		c.admins++
		if c.admitted < 0 {
			c.first, c.admitted, c.before = c.admin, i, was
		}
	}

	all := decode(t, c.admin.messages())
	var got []fixturePacket
	answered := false // with server_stats
	for n, p := range all[c.taken:] {
		if n == 0 && admission {
			c.labels[relabelled(t, p.Data, "sid")] = c.own
			c.labels[clientID(c.admin.sid)] = (strings.Replace(c.own, "sio-", "eio-", 1))[:12]
		}
		f := c.label(p)
		s := f.stats(t)
		if s == nil {
			got = append(got, f)
			continue
		}
		if admission && !answered && (n != len(got) || len(s["aggregatedEvents"].([]any)) != 0) {
			t.Errorf("%s: packet %d is %s, want server_stats without counts after the others", step.Step, n+1, p.Data)
		}
		answered = true
	}
	c.taken = len(all)
	if admission && !answered {
		t.Errorf("%s: no server_stats", step.Step)
	}
	c.comparePackets(step.Step, admission, got, want)

	if c.first != nil { // the counts are the same for every admin client
		var stats map[string]any
		all := decode(t, c.first.messages())
		for _, p := range all[c.counted:] {
			if s := c.label(p).stats(t); s != nil {
				stats = s
				c.count(s)
			}
		}
		c.counted = len(all)
		if wantStats != nil {
			if stats == nil {
				t.Fatalf("%s: no server_stats", step.Step)
			}
			c.compare(step.Step, stats, wantStats)
		}
	}
	if len(want) > 0 && want[0].Type == "CONNECT_ERROR" {
		c.admin.close() // as socket.io-client, whose only socket this was
	}
}

// relabelled returns the string member called name of an object.
func relabelled(t *testing.T, text json.RawMessage, name string) string {
	t.Helper()
	value, _ := object(t, text)[name].(string)
	return value
}

// label returns a packet with the IDs of the fixture. It learns that of a new session.
func (c *scenario) label(p parser.Packet) fixturePacket {
	c.t.Helper()
	var args []json.RawMessage
	if p.Type == parser.Event && json.Unmarshal(p.Data, &args) == nil && string(args[0]) == `"session"` && len(args[1]) == 34 {
		c.labels[strings.Trim(string(args[1]), `"`)] = "0123456789abcdef"
	}
	f := fixturePacket{Type: p.Type.String(), NSP: p.Namespace, Data: json.RawMessage(relabel(string(p.Data), c.labels, false))}
	if len(p.Attachments) > 0 {
		f.Type, f.Attachments = "BINARY_EVENT", p.Attachments
	}
	return f
}

// comparePackets compares the packets of a step by the rules of the contract.
func (c *scenario) comparePackets(step string, admission bool, got, want []fixturePacket) {
	c.t.Helper()
	want = slices.DeleteFunc(want, func(f fixturePacket) bool { // the expected deviations
		event, id := f.about(c.t)
		return admission && id == c.own && (event == "room_joined" || event == "socket_connected") ||
			step == "the session connects to a second namespace" && event == "socket_updated"
	})
	got = slices.DeleteFunc(got, func(f fixturePacket) bool { // adminView
		event, id := f.about(c.t)
		return event == "socket_updated" && id == c.own
	})
	a, b := c.bySocket(got, false), c.bySocket(want, true)
	for _, id := range slices.Sorted(maps.Keys(b)) {
		if !slices.Equal(a[id], b[id]) {
			c.t.Errorf("%s: about %q got\n%s\nwant\n%s", step, id, strings.Join(a[id], "\n"), strings.Join(b[id], "\n"))
		}
		delete(a, id)
	}
	for id, lines := range a {
		c.t.Errorf("%s: about %q got\n%s\nwant nothing", step, id, strings.Join(lines, "\n"))
	}
}

// about returns the name of an event and the ID of the socket that it is about, "" for another
// packet.
func (f fixturePacket) about(t *testing.T) (event, id string) {
	t.Helper()
	if !strings.HasSuffix(f.Type, "EVENT") {
		return "", ""
	}
	var args []any
	if err := json.Unmarshal(f.Data, &args); err != nil {
		t.Fatal(err)
	}
	event = args[0].(string)
	switch event {
	case "socket_connected", "socket_updated":
		id, _ = args[1].(map[string]any)["id"].(string)
	case "socket_disconnected", "event_received", "event_sent":
		id = args[2].(string)
	case "room_joined", "room_left":
		id = args[3].(string)
	}
	return event, id
}

// bySocket returns the packets as texts that can be compared, by the socket they are about.
func (c *scenario) bySocket(packets []fixturePacket, ofNode bool) map[string][]string {
	c.t.Helper()
	lines, ended := make(map[string][]string), make(map[string]int)
	for _, f := range packets {
		event, id := f.about(c.t)
		lines[id] = append(lines[id], c.render(f, ofNode))
		if event == "socket_disconnected" {
			ended[id] = len(lines[id])
		}
	}
	for id, n := range ended {
		slices.Sort(lines[id][n:]) // the room_left are a set
	}
	return lines
}

var (
	jsonTime   = regexp.MustCompile(`"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z"`)
	dateString = regexp.MustCompile(`^[A-Z][a-z]{2} [A-Z][a-z]{2} \d\d \d{4} \d\d:\d\d:\d\d GMT[+-]\d{4} \([^)]+\)$`)
)

// render returns the packet as a text without what the contract does not compare. That of Node is
// changed to what Go sends in its place.
func (c *scenario) render(f fixturePacket, ofNode bool) string {
	c.t.Helper()
	var data any
	if err := json.Unmarshal(jsonTime.ReplaceAll(f.Data, []byte(`"TIME"`)), &data); err != nil {
		c.t.Fatal(err)
	}
	if args, ok := data.([]any); ok && len(args) > 1 {
		switch args[0] {
		case "socket_connected":
			c.normalize(args[1].(map[string]any), ofNode)
		case "all_sockets":
			sockets := args[1].([]any)
			for _, s := range sockets {
				c.normalize(s.(map[string]any), ofNode)
			}
			slices.SortFunc(sockets, func(a, b any) int {
				return strings.Compare(a.(map[string]any)["id"].(string), b.(map[string]any)["id"].(string))
			})
		}
	}
	text, err := json.Marshal(data)
	if err != nil {
		c.t.Fatal(err)
	}
	return f.Type + " " + f.NSP + " " + string(text) + fmt.Sprint(f.Attachments)
}

// normalize changes the record of a socket for the comparison.
func (c *scenario) normalize(s map[string]any, ofNode bool) {
	c.t.Helper()
	slices.SortFunc(s["rooms"].([]any), func(a, b any) int { return strings.Compare(a.(string), b.(string)) })
	h := s["handshake"].(map[string]any)
	if issued, ok := h["issued"].(float64); !ok || issued <= 0 {
		c.t.Errorf("issued %v", h["issued"])
	}
	if text, _ := h["time"].(string); !dateString.MatchString(text) {
		c.t.Errorf("time %v", h["time"])
	}
	h["issued"], h["time"] = "ISSUED", "TIME"

	set := map[string]bool{ // by the actions
		"authorization": true, "cookie": true, "x-forwarded-for": true, "cf-connecting-ip": true, "sec-websocket-key": true,
		"room": true, "user": true, "token": true,
	}
	u, err := url.Parse(h["url"].(string))
	if err != nil {
		c.t.Fatal(err)
	}
	query := map[string]any{}
	for name, values := range u.Query() {
		query[name] = strings.Join(values, " ")
	}
	h["url"] = u.Path
	h["values"] = query
	hidden := DefaultRedactNames()
	for _, member := range []string{"headers", "query", "values"} {
		values := h[member].(map[string]any)
		for name := range values {
			switch {
			case !set[name], ofNode && (name == "authorization" || name == "cookie"):
				delete(values, name)
			case ofNode && slices.Contains(hidden, name):
				values[name] = redacted
			}
		}
	}

	if data, _ := s["data"].(map[string]any); !ofNode && s["id"] == c.own {
		view, _ := data["adminView"].(map[string]any)
		if len(data) != 1 || len(view) != 4 || view["state"] != stateComplete || view["shown"] != view["connected"] || view["dropped"] != 0.0 {
			c.t.Errorf("data of the own socket: %v", s["data"])
		}
		s["data"] = map[string]any{}
	}
}

// unsettled returns the number of the last messages of an admin client that are not in the counts
// of the last server_stats: that, and before it the numbers of adminView.
func (c *scenario) unsettled(a *app) int {
	c.t.Helper()
	all := decode(c.t, a.messages())
	if i := len(all) - 2; strings.HasPrefix(string(all[i].Data), `["socket_updated",`) && strings.Contains(string(all[i].Data), `"adminView"`) {
		return 2
	}
	return 1
}

// count checks the form of a server_stats and adds up its counts.
func (c *scenario) count(stats map[string]any) {
	t := c.t
	t.Helper()
	hostname, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	if stats["hostname"] != hostname || stats["pid"] != float64(os.Getpid()) {
		t.Errorf("hostname %v, pid %v", stats["hostname"], stats["pid"])
	}
	if _, ok := stats["uptime"].(float64); !ok {
		t.Errorf("uptime %v", stats["uptime"])
	}
	packets, bytes := make(map[string]float64), make(map[string]float64) // by direction and second
	for _, e := range stats["aggregatedEvents"].([]any) {
		e := e.(map[string]any)
		at, kind, n := e["timestamp"].(float64), e["type"].(string), e["count"].(float64)
		sub, has := e["subType"]
		if has != (kind == "rawDisconnection") || len(e) != 3 && !has || len(e) > 4 || n <= 0 {
			t.Errorf("aggregated event %v", e)
		}
		second := time.UnixMilli(int64(at))
		if second.Nanosecond() != 0 || second.Before(c.begun.Truncate(time.Second)) || second.After(time.Now()) {
			t.Errorf("aggregated event at %v", second)
		}
		if direction, ok := strings.CutPrefix(kind, "bytes"); ok {
			bytes[direction+second.String()] += n
			continue
		}
		if direction, ok := strings.CutPrefix(kind, "packets"); ok {
			packets[direction+second.String()] += n
		}
		if has {
			kind += " " + sub.(string)
		}
		if kind == "packetsOut" {
			c.out += int(n)
		} else {
			c.since[kind] += int(n)
		}
	}
	if !maps.EqualFunc(packets, bytes, func(packets, bytes float64) bool { return bytes >= packets }) {
		t.Errorf("packets %v and bytes %v", packets, bytes)
	}
}

// compare compares the last server_stats of a step, and the counts since the one before, with
// that of the fixture.
func (c *scenario) compare(step string, got, want map[string]any) {
	t := c.t
	t.Helper()
	const base, second = 1767225600000, 1000 // the clock of the recorder
	first := float64(base + second*(c.admitted+1))
	sums := make(map[string]int)
	for _, e := range want["aggregatedEvents"].([]any) {
		e := e.(map[string]any)
		kind := e["type"].(string)
		if e["timestamp"].(float64) <= first || !slices.Contains([]string{"rawConnection", "rawDisconnection", "packetsIn"}, kind) {
			continue
		}
		if sub, ok := e["subType"]; ok {
			kind += " " + sub.(string)
		}
		sums[kind] += int(e["count"].(float64))
	}
	if !maps.Equal(c.since, sums) {
		t.Errorf("%s: counts %v, want %v", step, c.since, sums)
	}
	c.since = make(map[string]int)
	n := c.messages() - c.before - c.unsettled(c.first)
	if c.admin != c.first {
		n -= c.unsettled(c.admin)
	}
	if c.out != n {
		t.Errorf("%s: packetsOut %d, and the clients got %d messages", step, c.out, n)
	}
	names := func(m map[string]any) (names []string) {
		for _, n := range m["namespaces"].([]any) {
			n := n.(map[string]any)
			if n["name"] != "/unknown" { // which a command has created in Node
				names = append(names, fmt.Sprintf("%v %v", n["name"], n["socketsCount"]))
			}
		}
		return names
	}
	wanted := names(want)
	slices.Sort(wanted)
	if n := names(got); !slices.Equal(n, wanted) {
		t.Errorf("%s: namespaces %v, want %v", step, n, wanted)
	}
	members := func(m map[string]any) []string { return slices.Sorted(maps.Keys(m)) }
	if !slices.Equal(members(got), members(want)) {
		t.Errorf("%s: members %v, want %v", step, members(got), members(want))
	}
	if want["serverId"] == want["hostname"] {
		want["serverId"] = got["hostname"]
	}
	for _, name := range []string{"serverId", "clientsCount", "pollingClientsCount"} {
		if got[name] != want[name] {
			t.Errorf("%s: %s %v, want %v", step, name, got[name], want[name])
		}
	}
}
