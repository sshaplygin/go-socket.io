package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const allFeatures = `42/admin,["config",{"supportedFeatures":["EMIT","JOIN","LEAVE","DISCONNECT","MJOIN","MLEAVE","MDISCONNECT","AGGREGATED_EVENTS"]}]`

// member is an application socket of TestCommandSteps.
type member struct {
	nsp    string
	app    *app
	socket *socketio.Socket
	taken  int // the number of its messages that were compared
}

// TestCommandSteps runs the command steps of development.json with commands allowed in
// production mode. What the admin client of the fixture gets as live updates is compared with
// what has happened to the sockets.
func TestCommandSteps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := loadFixture(t, "development")
		srv, _, log := start(t, socketio.Options{}, Options{Authenticate: accept, AllowCommands: true})
		net := serve(t, srv)
		var last *socketio.Socket // that has connected
		var mu sync.Mutex
		var ended []string // of a step; mu guards it
		labels := make(map[string]string)
		create := func(name string) {
			nsp, err := srv.Namespace(bg, name)
			if err != nil {
				t.Fatal(err)
			}
			if err := nsp.OnConnect(func(_ context.Context, s *socketio.Socket) error { last = s; return nil }); err != nil {
				t.Fatal(err)
			}
			if err := nsp.OnDisconnect(func(_ context.Context, s *socketio.Socket, reason string) {
				if !strings.HasPrefix(reason, "client") && !strings.HasPrefix(reason, "transport") {
					mu.Lock()
					defer mu.Unlock()
					ended = append(ended, fmt.Sprintf(`["socket_disconnected",%q,%q,%q]`, name, s.ID(), reason))
				}
			}); err != nil {
				t.Fatal(err)
			}
		}
		create("/")
		create("/chat")

		admin := net.connect(t)
		admin.send("0" + strings.TrimPrefix(login, "40"))
		if config := admin.messages()[2]; "4"+config != allFeatures {
			t.Errorf("got %s", config)
		}
		log.take()

		members := make(map[string]*member)
		enter := func(name, nsp string, on *app) *member {
			if on == nil {
				on = net.connect(t)
			}
			on.send("0" + nsp + ",")
			m := &member{nsp: nsp, app: on, socket: last}
			members[name] = m
			labels[string(last.ID())] = ("sio-" + name + strings.Repeat("-", 20))[:20]
			return m
		}
		join := func(room socketio.Room, names ...string) {
			for _, name := range names {
				if err := members[name].socket.Join(room); err != nil {
					t.Fatal(err)
				}
			}
		}
		before := map[string]func(){ // what the steps without a command do, as far as it matters here
			"a WebSocket client connects":                 func() { enter("web", "/", nil) },
			"the session connects to a second namespace":  func() { enter("chat", "/chat", members["web"].app) },
			"a client connects with polling and upgrades": func() { enter("poll", "/", nil) },
			"a polling client connects":                   func() { enter("stay", "/", nil) },
			"a socket joins two rooms":                    func() { join("red", "web") },
			"a second socket joins a room":                func() { join("red", "poll") },
			"two clients connect and join a room": func() {
				enter("one", "/", nil)
				enter("two", "/", nil)
				join("group", "one", "two")
			},
			"a client connects outside the room": func() { enter("three", "/", nil) },
		}
		rooms := func() (all []string) {
			for _, m := range members {
				for _, room := range m.socket.Rooms() {
					all = append(all, fmt.Sprintf(`%q,%q,%q`, m.nsp, room, m.socket.ID()))
				}
			}
			return all
		}

		done, connections := 0, len(admin.messages())
		for _, step := range f.Steps {
			if act := before[step.Step]; act != nil {
				act()
				synctest.Wait()
				delete(before, step.Step)
			}
			command, ok := strings.CutPrefix(step.Step, "command: ")
			if !ok {
				continue
			}
			done++
			was := rooms()
			ended = nil
			for _, m := range members {
				m.taken = len(m.app.messages())
			}
			log.take()
			sent := step.Sent[0]
			text := relabel(string(sent.Data), labels, true)
			if n := len(sent.Attachments); n > 0 {
				admin.send(fmt.Sprintf("5%d-%s,%s", n, sent.NSP, text), sent.Attachments...)
			} else {
				admin.send("2" + sent.NSP + "," + text)
			}

			got, is := ended, rooms() // send has waited for the callbacks
			for _, room := range is {
				if !slices.Contains(was, room) {
					got = append(got, `["room_joined",`+room+`]`)
				}
			}
			for _, room := range was {
				if !slices.Contains(is, room) {
					got = append(got, `["room_left",`+room+`]`)
				}
			}
			for _, m := range members {
				got = append(got, m.events(t)...)
			}
			for i := range got {
				got[i] = relabel(got[i], labels, false)
			}
			var want []string
			kinds := make(map[string]int)
			for _, r := range step.Received {
				var args []json.RawMessage
				if err := json.Unmarshal(r.Data, &args); err != nil {
					t.Fatal(err)
				}
				line, err := json.Marshal(args[:len(args)-1]) // without the time
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, string(line)+fmt.Sprint(r.Attachments))
				kinds[strings.Trim(string(args[0]), `"`)]++
			}
			for i, line := range got {
				if !strings.HasPrefix(line, `["event_sent"`) {
					got[i] += "[]"
				}
			}
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Errorf("%s: got\n%s\nwant\n%s", command, strings.Join(got, "\n"), strings.Join(want, "\n"))
			}

			var args []any
			if err := json.Unmarshal(sent.Data, &args); err != nil {
				t.Fatal(err)
			}
			record := "DEBUG admin: command ignored sid command=join reason=unknown namespace"
			if len(want) > 0 {
				name, room, filter, sockets := args[0], any(""), any(""), len(want)
				at := 2
				switch name {
				case "join", "leave":
					room = args[2]
					at = 3
				case "_disconnect":
					at = 3
					sockets = kinds["socket_disconnected"]
					if args[2] == true {
						sockets = 1 // it closes the session, which has another socket
					}
				}
				if at < len(args) && args[at] != nil {
					filter = args[at]
				}
				record = fmt.Sprintf("INFO admin: command sid command=%v target=%v room=%v filter=%v sockets=%d", name, args[1], room, filter, sockets)
			}
			records := log.take()
			for i := range records {
				records[i] = relabel(records[i], labels, false)
			}
			if !slices.Equal(records, []string{record}) {
				t.Errorf("%s: records %v, want %s", command, records, record)
			}
		}
		if done != 16 || len(before) != 0 {
			t.Errorf("%d command steps ran, and these others did not: %v", done, before)
		}
		if n := len(admin.messages()); n != connections {
			t.Errorf("the admin client got %d answers", n-connections)
		}
	})
}

// decode returns the packets of messages, in which attachments follow their envelope.
func decode(t *testing.T, messages []string) (packets []parser.Packet) {
	t.Helper()
	for i := 0; i < len(messages); i++ {
		n := 0
		if messages[i][0] == '5' {
			_, _ = fmt.Sscanf(messages[i], "5%d-", &n)
		}
		attachments := make([][]byte, 0, n)
		for _, b := range messages[i+1 : i+1+n] {
			attachments = append(attachments, []byte(b))
		}
		p, err := parser.Decode([]byte(messages[i]), attachments, parser.Limits{})
		if err != nil {
			t.Fatalf("%s: %v", messages[i], err)
		}
		packets = append(packets, p)
		i += n
	}
	return packets
}

// events returns the events of the member's namespace that came since the start of the step, in
// the form of event_sent.
func (m *member) events(t *testing.T) (events []string) {
	for _, p := range decode(t, m.app.messages()[m.taken:]) {
		if p.Type == parser.Event && p.Namespace == m.nsp {
			events = append(events, fmt.Sprintf(`["event_sent",%q,%q,%s]`, p.Namespace, m.socket.ID(), p.Data)+fmt.Sprint(p.Attachments))
		}
	}
	return events
}

// TestCommandArguments has commands that are ignored although commands are allowed, each with
// the reason, and the forms that Node takes.
func TestCommandArguments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, log := start(t, socketio.Options{}, Options{DisableAuth: true, AllowCommands: true})
		var user *socketio.Socket
		root, err := srv.Namespace(bg, "/")
		if err != nil {
			t.Fatal(err)
		}
		if err := root.OnConnect(func(_ context.Context, s *socketio.Socket) error { user = s; return nil }); err != nil {
			t.Fatal(err)
		}
		app := open(t, srv)
		app.send("40")
		app.next()
		p := open(t, srv)
		p.send("40/admin,")
		p.next()
		p.expect(allFeatures)
		p.settle()
		log.take()
		run := func(event string) []string {
			t.Helper()
			p.send(event)
			synctest.Wait()
			return log.take()
		}
		for _, c := range []struct{ event, reason string }{
			{`["join"]`, "arguments"},
			{`["join","/"]`, "arguments"},
			{`["join","/",""]`, "arguments"},
			{`["join","/",null]`, "arguments"},
			{`["join",null,"x"]`, "arguments"},
			{`["join",1,"x"]`, "arguments"},
			{`["join","/",["x"]]`, "arguments"},
			{`["join","/","x",1]`, "arguments"},
			{`["leave","/"]`, "arguments"},
			{`["leave","/",7]`, "arguments"},
			{`["leave","/","x",{}]`, "arguments"},
			{`["_disconnect","/"]`, "arguments"},
			{`["_disconnect","/",null]`, "arguments"},
			{`["_disconnect","/","true"]`, "arguments"},
			{`["_disconnect","/",1]`, "arguments"},
			{`["_disconnect",{},true]`, "arguments"},
			{`["_disconnect","/",true,true]`, "arguments"},
			{`["emit","/"]`, "arguments"},
			{`["emit","/",null]`, "arguments"},
			{`["emit","/",null,""]`, "arguments"},
			{`["emit","/",null,1]`, "arguments"},
			{`["emit","/",1,"x"]`, "arguments"},
			{`["emit",[],null,"x"]`, "arguments"},
			{`["kick","/",true]`, "unknown command"},
			{`["Join","/","x"]`, "unknown command"},
			{`[7,"/","x"]`, "unknown command"},
			{`["join","/none","x"]`, "unknown namespace"},
			{`["_disconnect","/none",true]`, "unknown namespace"},
			{`["emit","/none",null,"x"]`, "unknown namespace"},
			{`["emit","/admin",null,"config",{}]`, "admin namespace"},
			{`["emit","admin",null,"config",{}]`, "admin namespace"},
		} {
			var name any
			if err := json.Unmarshal([]byte(c.event), &[]any{&name}); err != nil {
				t.Fatal(err)
			}
			want := fmt.Sprintf("DEBUG admin: command ignored sid command=%v reason=%s", name, c.reason)
			if got := run("42/admin," + c.event); !slices.Equal(got, []string{want}) {
				t.Errorf("%s: %v, want %s", c.event, got, want)
			}
		}
		if got := app.settle(); len(got) != 0 || !user.Connected() || len(user.Rooms()) != 1 {
			t.Errorf("after ignored commands: %v, connected %v, rooms %v", got, user.Connected(), user.Rooms())
		}
		p.settle()

		for _, c := range []struct{ event, record string }{
			{`["join","/","x",null,"more",{}]`, "command=join target=/ room=x filter= sockets=1"},
			{`["leave","","x","",1]`, "command=leave target=/ room=x filter= sockets=1"},
			{`7["join","/","y"]`, "command=join target=/ room=y filter= sockets=1"},
			{`["join","/","z","nobody"]`, "command=join target=/ room=z filter=nobody sockets=0"},
			{`["join","admin","ops"]`, "command=join target=/admin room=ops filter= sockets=1"},
		} {
			if got, want := run("42/admin,"+c.event), "INFO admin: command sid "+c.record; !slices.Equal(got, []string{want}) {
				t.Errorf("%s: %v, want %s", c.event, got, want)
			}
		}
		if rooms := user.Rooms(); len(rooms) != 2 || !slices.Contains(rooms, "y") {
			t.Errorf("rooms %v", rooms)
		}

		// A name that Socket.IO reserves can be in no packet.
		if got := run(`42/admin,["emit","/",null,"connect"]`); len(got) != 1 || !strings.HasPrefix(got[0], "WARN admin: command failed sid command=emit target=/ room= filter= sockets=0 err=") {
			t.Errorf("a reserved name: %v", got)
		}
		if got := p.settle(); len(got) != 0 { // neither is the acknowledgement 7 answered
			t.Errorf("the admin client got %v", got)
		}

		// A client that selects itself is ended with the others, and its command is recorded.
		q := open(t, srv)
		q.send("40/admin,")
		q.next()
		q.expect(allFeatures)
		q.next()
		log.take()
		equal(t, run(`42/admin,["_disconnect","/admin",false]`), []string{
			"INFO admin: command sid command=_disconnect target=/admin room= filter= sockets=2",
		})
		equal(t, p.settle(), []string{"41/admin,"})
		equal(t, q.settle(), []string{"41/admin,"})
	})
}

// slowAdapter is a memory adapter whose AddAll takes one second for the room "slow". A real
// adapter does not block there.
type slowAdapter struct {
	socketio.Adapter
	socketio.SocketCommander
}

func (a slowAdapter) AddAll(sid socketio.SocketID, rooms []socketio.Room) {
	if slices.Contains(rooms, "slow") {
		time.Sleep(time.Second)
	}
	a.Adapter.AddAll(sid, rooms)
}

// TestCommandTimeout has commands over ten sockets, of which each takes one second.
func TestCommandTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, log := start(t, socketio.Options{
			Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
				inner, err := socketio.MemoryAdapter(ctx, nsp)
				if err != nil {
					return nil, err
				}
				return slowAdapter{inner, inner.(socketio.SocketCommander)}, nil
			},
			Hooks: &socketio.Hooks{MessageQueued: func(_ context.Context, e socketio.EmitInfo) {
				if e.Event == "slow" {
					time.Sleep(time.Second)
				}
			}},
		}, Options{DisableAuth: true, AllowCommands: true, CommandTimeout: 4500 * time.Millisecond})
		root, err := srv.Namespace(bg, "/")
		if err != nil {
			t.Fatal(err)
		}
		var sockets []*socketio.Socket
		if err := root.OnConnect(func(_ context.Context, s *socketio.Socket) error { sockets = append(sockets, s); return nil }); err != nil {
			t.Fatal(err)
		}
		net := serve(t, srv)
		var apps []*app
		for range 10 {
			c := net.connect(t)
			c.send("0")
			apps = append(apps, c)
		}
		members := func() (n int) {
			for _, s := range sockets {
				if slices.Contains(s.Rooms(), "slow") {
					n++
				}
			}
			return n
		}
		admin := net.connect(t)
		admin.send("0/admin,")
		log.take()

		admin.send(`2/admin,["join","/","slow"]`)
		admin.send(`2/admin,["emit","/",null,"slow"]`) // waits for the first one, with its own time
		time.Sleep(5*time.Second - time.Nanosecond)
		equal(t, log.take(), nil)
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		equal(t, log.take(), []string{"WARN admin: command failed sid command=join target=/ room=slow filter= sockets=5 " +
			"err=socketio: SocketsJoin stopped with 5 of 10 recipients not tried: context deadline exceeded"})
		if n := members(); n != 5 {
			t.Errorf("%d sockets joined, want 5", n)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		equal(t, log.take(), []string{"WARN admin: command failed sid command=emit target=/ room= filter= sockets=5 " +
			"err=socketio: broadcast stopped with 5 of 10 recipients not tried: context deadline exceeded"})
		reached := 0
		for _, c := range apps {
			reached += len(c.messages()) - 1
		}
		if reached != 5 {
			t.Errorf("%d sockets got the event, want 5", reached)
		}

		// Close ends a command that runs and waits for it.
		admin.send(`2/admin,["join","/","slow"]`)
		time.Sleep(500 * time.Millisecond)
		took(t, 500*time.Millisecond, func() { _ = a.Close() })
		if got := log.take(); len(got) != 1 || !strings.Contains(got[0], " sockets=1 ") || !strings.HasSuffix(got[0], "context canceled") {
			t.Errorf("records %v", got)
		}
		noGoroutine(t)
	})
}

// TestCommandsWithoutCapability has an adapter that is no SocketCommander.
func TestCommandsWithoutCapability(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, log := start(t, socketio.Options{Adapter: func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
			inner, err := socketio.MemoryAdapter(ctx, nsp)
			return struct{ socketio.Adapter }{inner}, err
		}}, Options{DisableAuth: true, AllowCommands: true})
		if _, err := srv.Namespace(bg, "/"); err != nil {
			t.Fatal(err)
		}
		app, p := open(t, srv), open(t, srv)
		app.send("40")
		app.next()
		p.send("40/admin,")
		p.next()
		p.expect(`42/admin,["config",{"supportedFeatures":["EMIT","AGGREGATED_EVENTS"]}]`)
		log.take()
		for _, command := range []string{`"join","/","x"`, `"leave","/","x"`, `"_disconnect","/",true`} {
			p.send("42/admin,[" + command + "]")
		}
		p.send(`42/admin,["emit","/",null,"notice",1]`)
		app.expect(`42["notice",1]`)
		synctest.Wait()
		ignored := func(name string) string {
			return "DEBUG admin: command ignored sid command=" + name + " reason=unsupported"
		}
		equal(t, log.take(), []string{
			ignored("join"), ignored("leave"), ignored("_disconnect"),
			"INFO admin: command sid command=emit target=/ room= filter= sockets=1",
		})
	})
}

// TestCommandNamespaces has a namespace whose adapter does not come from the factory of the module.
func TestCommandNamespaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts, a := instrument(t, socketio.Options{}, Options{DisableAuth: true, AllowCommands: true})
		instrumented := opts.Adapter
		opts.Adapter = func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
			if nsp.Name() == "/own" {
				return socketio.MemoryAdapter(ctx, nsp)
			}
			return instrumented(ctx, nsp)
		}
		srv := newServer(t, opts)
		if err := a.Start(bg, srv); err != nil {
			t.Fatal(err)
		}
		n := serve(t, srv)
		own := application(t, srv, n, "/own")()
		admin := n.connect(t)
		admin.send("0/admin,")
		admin.send(`2/admin,["join","own","red"]`)
		if rooms := own.socket.Rooms(); !slices.Contains(rooms, "red") {
			t.Errorf("rooms %v", rooms)
		}
	})
}
