package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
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
		Mode     string
		Readonly bool
		ServerID string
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

// render returns the packet as a text that is the same for every order of object members.
func (f fixturePacket) render(t *testing.T) string {
	t.Helper()
	var data any
	if err := json.Unmarshal(f.Data, &data); err != nil {
		t.Fatal(err)
	}
	text, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	return f.Type + " " + f.NSP + " " + string(text)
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

	net     *network
	clients []*app
	admin   *app // the admin client of the last CONNECT
	taken   int  // the number of its messages that were compared

	labels  map[string]string // of the fixture, by the ID that Go has in its place
	actions map[string]func() // what a step does beside its packets, by its title

	admitted int // the first step with an admin client, or -1
	before   int // the messages of the clients before that step

	since map[string]int // the counts since the last step with server_stats
	out   int            // packetsOut from the first admission on
}

// TestFixtures runs the steps of the fixtures and compares the packets that the admin client
// gets as docs/ADMIN_UI.md, Comparison with the fixtures, says. The namespaces of server_stats
// are left to stage B4 of docs/ROADMAP.md.
func TestFixtures(t *testing.T) {
	for _, name := range []string{"authentication", "production-read-only", "production"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { runFixture(t, name) })
		})
	}
}

func runFixture(t *testing.T, name string) {
	c := &scenario{t: t, begun: time.Now(), labels: make(map[string]string), admitted: -1, since: make(map[string]int)}
	c.fixture = loadFixture(t, name)
	f := c.fixture
	if f.Instrument.Mode != "production" || time.Duration(f.StatsInterval)*time.Millisecond != statsInterval {
		t.Fatalf("the fixture has %+v and an interval of %d ms", f.Instrument, f.StatsInterval)
	}
	srv, _, log := start(t, socketio.Options{}, Options{
		Authenticate: basic(t), ServerID: f.Instrument.ServerID, AllowCommands: !f.Instrument.Readonly,
	})
	c.net = serve(t, srv)
	root, err := srv.Namespace(bg, "/")
	if err != nil {
		t.Fatal(err)
	}
	var web *app
	var user *socketio.Socket
	if err := root.OnConnect(func(_ context.Context, s *socketio.Socket) error { user = s; return nil }); err != nil {
		t.Fatal(err)
	}
	enter := func() { // an application client connects
		web = c.connect()
		web.send("0")
		c.labels[string(user.ID())] = "sio-web-------------"
	}
	var records []string
	switch name {
	case "production-read-only": // the client is there before the first step
		enter()
		defer func() {
			if got := web.messages(); len(got) != 1 || !user.Connected() || !slices.Equal(user.Rooms(), []socketio.Room{socketio.Room(user.ID())}) {
				t.Errorf("after the commands: the client got %v, connected %v, rooms %v", got, user.Connected(), user.Rooms())
			}
		}()
		for _, command := range []string{"join", "leave", "emit", "_disconnect"} {
			records = append(records, "DEBUG admin: command ignored sid command="+command+" reason=read-only")
		}
	case "production":
		c.actions = map[string]func(){
			"a client connects, joins a room, sets data and emits": func() {
				enter()
				socketio.SetData(user, map[string]string{"user": "alice"})
				err := errors.Join(user.Join("red"), socketio.NewEvent[struct{}]("hello").Emit(bg, user, struct{}{}))
				if err != nil {
					t.Error(err)
				}
				web.send(`2["hello"]`)
			},
			"commands: join, emit to the room and leave": func() {
				if got := web.messages(); got[len(got)-1] != `2["notice","text"]` || len(user.Rooms()) != 2 {
					t.Errorf("the client got %v and is in %v", got, user.Rooms())
				}
			},
			"command: disconnect one socket": func() {
				if got := web.messages(); got[len(got)-1] != "1" || user.Connected() {
					t.Errorf("the client got %v, connected %v", got, user.Connected())
				}
				web.close() // as socket.io-client, whose only socket this was
			},
		}
		records = []string{
			"INFO admin: command sid command=join target=/ room=green filter=sio-web------------- sockets=1",
			"INFO admin: command sid command=emit target=/ room= filter=green sockets=1",
			"INFO admin: command sid command=leave target=/ room=green filter=sio-web------------- sockets=1",
			"INFO admin: command sid command=_disconnect target=/ room= filter=sio-web------------- sockets=1",
		}
	}
	for i := range f.Steps {
		c.step(i)
	}
	if c.admitted < 0 {
		t.Fatal("no admin client was admitted")
	}
	var commands []string
	for _, line := range log.take() {
		if strings.Contains(line, "command") {
			commands = append(commands, relabel(line, c.labels, false))
		}
	}
	equal(t, commands, records)
}

func (c *scenario) connect() *app {
	a := c.net.connect(c.t)
	c.clients = append(c.clients, a)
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
	for _, sent := range step.Sent {
		if sent.Type == "CONNECT" {
			c.admin, c.taken = c.connect(), 0
			c.admin.send("0" + sent.NSP + "," + string(sent.Data))
			continue
		}
		c.admin.send("2" + sent.NSP + "," + relabel(string(sent.Data), c.labels, true))
	}
	if act := c.actions[step.Step]; act != nil {
		act()
	}

	var want []string
	var wantStats map[string]any
	admission := false
	for _, r := range step.Received {
		if s := r.stats(t); s != nil {
			wantStats = s
			continue
		}
		line := r.render(t)
		if r.Type == "CONNECT" { // Go sends nothing before it
			want = slices.Insert(want, 0, line)
			admission = true
		} else {
			want = append(want, line)
		}
	}
	if wantStats != nil {
		time.Sleep(statsInterval) // everything of the steps before is counted by then
	}
	if admission && c.admitted < 0 {
		c.admitted, c.before = i, was
	}

	var got []string
	var stats map[string]any
	all := c.admin.messages()
	for n, m := range all[c.taken:] {
		p := c.decode(m)
		s := p.stats(t)
		if s == nil {
			got = append(got, p.render(t))
			continue
		}
		stats = s
		c.count(s)
		if admission && (n != len(want) || len(s["aggregatedEvents"].([]any)) != 0) {
			t.Errorf("%s: packet %d is %s, want server_stats without counts after the others", step.Step, n+1, m)
		}
	}
	c.taken = len(all)
	if !slices.Equal(got, want) {
		t.Errorf("%s: got\n%s\nwant\n%s", step.Step, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if (admission || wantStats != nil) && stats == nil {
		t.Fatalf("%s: no server_stats", step.Step)
	}
	if wantStats != nil {
		c.compare(step.Step, stats, wantStats)
	}
	if len(want) > 0 && strings.HasPrefix(want[0], "CONNECT_ERROR") {
		c.admin.close() // as socket.io-client, whose only socket this was
	}
}

// decode returns a message with the IDs of the fixture. It learns those of the admin client.
func (c *scenario) decode(m string) fixturePacket {
	c.t.Helper()
	p, err := parser.Decode([]byte(m), nil, parser.Limits{})
	if err != nil {
		c.t.Fatalf("%s: %v", m, err)
	}
	var ack struct{ SID string }
	var args []json.RawMessage
	switch {
	case p.Type == parser.Connect && json.Unmarshal(p.Data, &ack) == nil && len(ack.SID) == 20:
		c.labels[ack.SID] = "sio-admin-----------"
	case p.Type == parser.Event && json.Unmarshal(p.Data, &args) == nil && string(args[0]) == `"session"` && len(args[1]) == 34:
		c.labels[strings.Trim(string(args[1]), `"`)] = "0123456789abcdef"
	}
	return fixturePacket{Type: p.Type.String(), NSP: p.Namespace, Data: json.RawMessage(relabel(string(p.Data), c.labels, false))}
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
	if n := c.messages() - c.before - 1; c.out != n { // the last server_stats is not in the counts
		t.Errorf("%s: packetsOut %d, and the clients got %d messages", step, c.out, n)
	}
	delete(want, "namespaces") // stage B4
	members := func(m map[string]any) []string { return slices.Sorted(maps.Keys(m)) }
	if !slices.Equal(members(got), members(want)) {
		t.Errorf("%s: members %v, want %v", step, members(got), members(want))
	}
	for _, name := range []string{"serverId", "clientsCount", "pollingClientsCount"} {
		if got[name] != want[name] {
			t.Errorf("%s: %s %v, want %v", step, name, got[name], want[name])
		}
	}
}
