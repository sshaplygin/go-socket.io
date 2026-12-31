package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// ui does with the events of an admin client what the pinned UI does (docs/ADMIN_UI.md, Server to
// UI), and reports what would show a wrong state there.
type ui struct {
	t       *testing.T
	app     *app
	taken   int
	sockets map[string]*uiSocket // nil before the first all_sockets
	log     []string             // the events since the last call of events, without the numbers of adminView
	view    adminView
	lists   int // the number of all_sockets
}

type uiSocket struct {
	ID        string                     `json:"id"`
	Namespace string                     `json:"nsp"`
	Transport string                     `json:"transport"`
	Data      map[string]json.RawMessage `json:"data"`
	Rooms     []string                   `json:"rooms"`
}

// admin connects a client to /admin.
func (n *network) admin(t *testing.T) *ui { t.Helper(); return adminOver(t, n.connect(t)) }

// adminOver makes the client a one of /admin.
func adminOver(t *testing.T, a *app) *ui {
	t.Helper()
	a.write(frame.String, "0/admin,")
	return &ui{t: t, app: a}
}

// update applies what has arrived.
func (u *ui) update() {
	t := u.t
	t.Helper()
	all := decode(t, u.app.messages())
	for _, p := range all[u.taken:] {
		if p.Type != parser.Event {
			u.log = append(u.log, p.Type.String())
			continue
		}
		var args []json.RawMessage
		if err := json.Unmarshal(p.Data, &args); err != nil {
			t.Fatal(err)
		}
		text := func(i int) (s string) {
			if err := json.Unmarshal(args[i], &s); err != nil {
				t.Fatalf("%s: %v", p.Data, err)
			}
			return s
		}
		var s uiSocket
		switch name := text(0); name {
		case "config", "server_stats":
			u.log = append(u.log, name)
		case "all_sockets":
			var list []*uiSocket
			if err := json.Unmarshal(args[1], &list); err != nil {
				t.Fatal(err)
			}
			u.sockets = make(map[string]*uiSocket)
			for _, s := range list {
				u.sockets[s.ID] = s
			}
			if len(u.sockets) != len(list) {
				t.Errorf("a socket is twice in %s", args[1])
			}
			u.own(list[0].Data)
			u.lists++
			u.log = append(u.log, fmt.Sprintf("all_sockets %d", len(list)))
		case "socket_connected":
			if err := json.Unmarshal(args[1], &s); err != nil {
				t.Fatal(err)
			}
			if u.sockets[s.ID] != nil {
				t.Errorf("the socket %s has connected twice", s.ID)
			}
			u.sockets[s.ID] = &s
			u.log = append(u.log, "+"+s.ID)
		case "socket_disconnected":
			if id := text(2); u.sockets[id] == nil {
				t.Errorf("the end of the unknown socket %s", id)
			} else {
				delete(u.sockets, id)
				u.log = append(u.log, "-"+id)
			}
		case "socket_updated":
			if err := json.Unmarshal(args[1], &s); err != nil {
				t.Fatal(err)
			}
			known := u.sockets[s.ID]
			switch {
			case known == nil:
				t.Errorf("an update of the unknown socket %s", s.ID)
			case s.Transport != "":
				known.Transport = s.Transport
			case s.Data["adminView"] != nil:
				u.own(s.Data)
				u.log = append(u.log, u.view.State)
			default:
				maps.Copy(known.Data, s.Data)
			}
		case "room_joined":
			if known := u.sockets[text(3)]; known != nil {
				if slices.Contains(known.Rooms, text(2)) {
					t.Errorf("the socket %s has joined %s twice", known.ID, text(2))
				}
				known.Rooms = append(known.Rooms, text(2))
			}
		case "room_left":
			if known := u.sockets[text(3)]; known != nil {
				if !slices.Contains(known.Rooms, text(2)) {
					t.Errorf("the socket %s has left %s, where it was not", known.ID, text(2))
				}
				known.Rooms = slices.DeleteFunc(known.Rooms, func(r string) bool { return r == text(2) })
			}
		case "event_received", "event_sent":
			if u.sockets[text(2)] == nil {
				t.Errorf("an event of the unknown socket %s", text(2))
			}
			u.log = append(u.log, fmt.Sprintf("%s %s", name, args[3]))
		}
	}
	u.taken = len(all)
}

func (u *ui) own(data map[string]json.RawMessage) {
	u.t.Helper()
	if err := json.Unmarshal(data["adminView"], &u.view); err != nil {
		u.t.Fatalf("own data %s: %v", data, err)
	}
}

// events returns what has arrived since the last call.
func (u *ui) events() []string {
	u.t.Helper()
	u.update()
	log := u.log
	u.log = nil
	return log
}

// shows compares the UI with the state of the server.
func (u *ui) shows(srv *socketio.Server) {
	u.t.Helper()
	u.update()
	snap := srv.Snapshot(1 << 20)
	if len(snap.Sockets) != len(u.sockets) {
		u.t.Errorf("the UI has %d sockets, the server %d", len(u.sockets), len(snap.Sockets))
	}
	for _, s := range snap.Sockets {
		known := u.sockets[s.Info.SocketID]
		if known == nil {
			u.t.Errorf("the UI misses the socket %s of %s", s.Info.SocketID, s.Info.Namespace)
			continue
		}
		want := make([]string, 0, len(s.Rooms))
		for _, r := range s.Rooms {
			want = append(want, string(r))
		}
		slices.Sort(want)
		slices.Sort(known.Rooms)
		if !slices.Equal(known.Rooms, want) {
			u.t.Errorf("the UI has the socket %s in %v, want %v", known.ID, known.Rooms, want)
		}
	}
}

// application returns a function that connects a websocket client to a new namespace.
func application(t *testing.T, srv *socketio.Server, n *network, name string) func() *member {
	t.Helper()
	return applicationOver(t, srv, name, n.connect)
}

func applicationOver(t *testing.T, srv *socketio.Server, name string, connect func(*testing.T) *app) func() *member {
	t.Helper()
	nsp, err := srv.Namespace(bg, name)
	if err != nil {
		t.Fatal(err)
	}
	var last *socketio.Socket
	if err := nsp.OnConnect(func(_ context.Context, s *socketio.Socket) error { last = s; return nil }); err != nil {
		t.Fatal(err)
	}
	return func() *member {
		t.Helper()
		c := connect(t)
		c.send("0" + name + ",")
		return &member{nsp: name, app: c, socket: last}
	}
}

func send(t *testing.T, s *socketio.Socket, name string, args ...string) {
	t.Helper()
	var values parser.Arguments
	for _, a := range args {
		values.Values = append(values.Values, quote(a))
	}
	if err := s.SendPacket(bg, event(t, name, values)); err != nil {
		t.Error(err)
	}
}

// observed reports whether the module has an observer.
func (a *Admin) observed() bool { return a.views.Load() != nil }

func TestDevelopmentClients(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tooMany = `4/admin,{"message":"too many admin clients"}`
		srv, a, log := start(t, socketio.Options{}, Options{
			DisableAuth: true, Mode: ModeDevelopment, MaxDevelopmentClients: 2,
			RedactData: func(namespace string, data json.RawMessage) json.RawMessage {
				t.Errorf("RedactData got %s of %s", data, namespace)
				return data
			},
		})
		log.take()
		n := serve(t, srv)
		if a.observed() {
			t.Error("the server is observed without a client")
		}
		first := n.admin(t)
		synctest.Wait()
		a.mu.Lock()
		sockets := slices.Collect(maps.Keys(a.clients))
		a.mu.Unlock()
		socketio.SetData(sockets[0], "secret") // by the application: no admin client gets it
		second := n.admin(t)
		equal(t, first.events()[:4], []string{"CONNECT", "config", "all_sockets 1", "server_stats"})
		second.shows(srv)
		for _, u := range []*ui{first, second} {
			u.shows(srv)
			var own []string
			for id, s := range u.sockets { // each sees its own view only
				if s.Data["adminView"] != nil {
					own = append(own, id)
				} else if len(s.Data) != 0 {
					t.Errorf("data %s", s.Data)
				}
			}
			if len(own) != 1 {
				t.Errorf("adminView is in %v", own)
			}
		}
		if first.view != (adminView{stateComplete, 1, 1, 0}) || second.view != (adminView{stateComplete, 2, 2, 0}) {
			t.Errorf("views %+v and %+v", first.view, second.view)
		}
		synctest.Wait()
		log.take()
		third := n.connect(t)
		third.send("0/admin,")
		equal(t, third.messages(), []string{tooMany})
		equal(t, log.take(), []string{"WARN admin: login failed sid remote_addr reason=too many clients"})

		// A client that leaves makes room at once.
		second.app.send("1/admin,")
		third.send("0/admin,")
		if got := third.messages(); len(got) < 4 || !strings.HasPrefix(got[1], "0/admin,") {
			t.Errorf("after a client has left: %v", got)
		}

		// One whose connection is lost keeps its place until its session ends.
		quiet := open(t, srv)
		third.send("1/admin,")
		quiet.send("40/admin,")
		synctest.Wait()
		took(t, 80*time.Second, func() { // the ping interval and timeout
			for a.marks() == 2 {
				fourth := n.connect(t)
				fourth.send("0/admin,")
				if got := fourth.messages(); a.marks() == 2 && !slices.Equal(got, []string{tooMany}) {
					t.Errorf("before the session of the lost client has ended: %v", got)
				}
				fourth.close()
				time.Sleep(time.Second)
				synctest.Wait()
			}
		})
		first.shows(srv)

		first.app.close()
		noGoroutine(t)
		if a.observed() {
			t.Error("the server is observed after the last client has left")
		}
	})
}

// TestOmittedArguments has events at and above MaxPayloadBytes, and one with a long name.
func TestOmittedArguments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, _ := start(t, socketio.Options{}, Options{
			DisableAuth: true, Mode: ModeDevelopment, MaxPayloadBytes: 1000,
			RedactArguments: func(namespace, event string, args parser.Arguments) parser.Arguments {
				if namespace == "/chat" && event == "secret" {
					args.Values[0] = json.RawMessage(redactedJSON)
				}
				return args
			},
		})
		n := serve(t, srv)
		web := application(t, srv, n, "/chat")()
		u := n.admin(t)
		u.events()
		large := strings.Repeat("x", 1000-len(`["note",""]`))
		web.app.send(`2/chat,["note","` + large + `"]`)
		web.app.send(`2/chat,["note","` + large + `x"]`)
		web.app.send(`51-/chat,["file",{"_placeholder":true,"num":0}]`, make([]byte, 1000))
		send(t, web.socket, "note", large+"xy")
		send(t, web.socket, strings.Repeat("n", 1000))
		web.app.send(`2/chat,["secret","password"]`)
		equal(t, u.events(), []string{
			`event_received ["note","` + large + `"]`,
			`event_received ["note","[omitted: 1001 bytes]"]`,
			fmt.Sprintf(`event_received ["file","[omitted: %d bytes]"]`, 1000+len(`["file",{"_placeholder":true,"num":0}]`)),
			`event_sent ["note","[omitted: 1002 bytes]"]`,
			`event_sent ["` + strings.Repeat("n", 256) + `","[omitted: 1004 bytes]"]`,
			`event_received ["secret","[redacted]"]`,
		})
	})
}

// TestLargeRecord has sockets with a large handshake, much data and many rooms, some of which are
// connected before the admin client.
func TestLargeRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 64 << 10
		srv, _, log := start(t, socketio.Options{MaxEventBytes: limit}, Options{DisableAuth: true, Mode: ModeDevelopment, MaxPayloadBytes: 1000})
		log.take()
		n := serve(t, srv)
		connect := application(t, srv, n, "/")
		root, err := srv.Namespace(bg, "/")
		if err != nil {
			t.Fatal(err)
		}
		half := strings.Repeat("x", limit/2)
		var prepare func(*socketio.Socket) // before the CONNECT ack
		if err := root.Use(func(_ context.Context, s *socketio.Socket, _ json.RawMessage) error {
			if prepare != nil {
				prepare(s)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		with := func(f func(*socketio.Socket)) *socketio.Socket {
			prepare = f
			defer func() { prepare = nil }()
			return connect().socket
		}
		data := func(s *socketio.Socket) { socketio.SetData(s, map[string]string{"text": half}) }
		rooms := func(s *socketio.Socket) {
			if err := s.Join(socketio.Room(half)); err != nil {
				t.Error(err)
			}
		}

		check := func(u *ui, name string, s *socketio.Socket, listed bool) {
			t.Helper()
			u.update()
			known := u.sockets[string(s.ID())]
			if known == nil != !listed {
				t.Errorf("%s: listed %v", name, known != nil)
			}
			if known != nil && (len(known.Data) != 0 || !slices.Equal(known.Rooms, []string{known.ID})) {
				t.Errorf("%s: %d members in data, %d rooms", name, len(known.Data), len(known.Rooms))
			}
		}
		early, crowded, small := with(data), with(rooms), connect().socket
		u := n.admin(t)
		check(u, "data in all_sockets", early, true)
		check(u, "rooms in all_sockets", crowded, false)
		check(u, "a small one", small, true)
		if u.view != (adminView{stateTruncated, 3, 4, 0}) {
			t.Errorf("view %+v", u.view)
		}
		equal(t, log.take(), []string{"INFO admin: login sid remote_addr by=none", "WARN admin: view truncated sid shown=3 connected=4"})

		late, lateCrowded := with(data), with(rooms)
		check(u, "data of a new socket", late, true)
		check(u, "rooms of a new socket", lateCrowded, false)
		send(t, crowded, "unseen")
		send(t, lateCrowded, "unseen")
		send(t, late, "seen")
		data(small)                                                    // the UI keeps what it has
		if err := small.Join(socketio.Room(half + half)); err != nil { // no message has room for it
			t.Fatal(err)
		}
		check(u, "a small one", small, true)
		if got := u.events(); got[len(got)-1] != `event_sent ["seen"]` {
			t.Errorf("events %v", got)
		}
		time.Sleep(statsInterval)
		u.update()
		if u.view != (adminView{stateTruncated, 4, 6, 1}) {
			t.Errorf("view %+v", u.view)
		}
	})
}

// TestInvalidText has text that is no UTF-8 in the data and the arguments that an application gives,
// which encoding/json takes and no packet can hold. It costs only the value that has it.
func TestInvalidText(t *testing.T) {
	const invalid = "\"\xff\""
	hide := func(string, json.RawMessage) json.RawMessage { return json.RawMessage(invalid) }
	for name, c := range map[string]struct {
		redact func(string, json.RawMessage) json.RawMessage
		data   string
	}{
		"SetData":    {nil, invalid},
		"RedactData": {hide, `{"a":1}`},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, _, _ := start(t, socketio.Options{}, Options{
					DisableAuth: true, Mode: ModeDevelopment, RedactData: c.redact,
					RedactArguments: func(_, _ string, args parser.Arguments) parser.Arguments {
						args.Values[0] = json.RawMessage(invalid)
						return args
					},
				})
				n := serve(t, srv)
				connect := application(t, srv, n, "/")
				root, err := srv.Namespace(bg, "/")
				if err != nil {
					t.Fatal(err)
				}
				if err := root.Use(func(_ context.Context, s *socketio.Socket, _ json.RawMessage) error {
					socketio.SetData(s, json.RawMessage(c.data))
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				early := connect()
				u := n.admin(t)
				equal(t, u.events(), []string{"CONNECT", "config", "all_sockets 2", "server_stats"})
				late := connect()
				equal(t, u.events(), []string{"+" + string(late.socket.ID())})
				for _, m := range []*member{early, late} {
					if data := u.sockets[string(m.socket.ID())].Data; data == nil || len(data) != 0 {
						t.Errorf("data %v, want an empty object", data)
					}
				}
				before := len(u.app.messages())
				socketio.SetData(early.socket, json.RawMessage(c.data))
				if got := u.app.messages()[before:]; len(got) != 1 || !strings.HasSuffix(got[0], `"nsp":"/","data":{}}]`) {
					t.Errorf("after SetData the UI got %v", got)
				}
				early.app.send(`2["note","text"]`)
				equal(t, u.events(), []string{`event_received ["note","[omitted: 9 bytes]"]`})
				time.Sleep(statsInterval) // the numbers of the view come with the statistics
				u.update()
				if u.view != (adminView{stateComplete, 3, 3, 0}) {
					t.Errorf("view %+v", u.view)
				}
			})
		})
	}
}

// TestFullMessage has sockets whose records fit in a message, but not all in one.
func TestFullMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 64 << 10
		srv, _, _ := start(t, socketio.Options{MaxEventBytes: limit}, Options{DisableAuth: true, Mode: ModeDevelopment, MaxPayloadBytes: 1000})
		n := serve(t, srv)
		connect := application(t, srv, n, "/")
		var apps []*member
		for range 5 {
			apps = append(apps, connect())
			socketio.SetData(apps[len(apps)-1].socket, map[string]string{"text": strings.Repeat("x", 20<<10)})
		}
		u := n.admin(t)
		u.update()
		if u.view != (adminView{State: stateTruncated, Shown: 4, Connected: 6}) || len(u.sockets) != 4 {
			t.Errorf("view %+v, %d sockets", u.view, len(u.sockets))
		}
		if size := len(u.app.messages()[2]); size > limit || size < 60<<10 {
			t.Errorf("all_sockets has %d bytes", size)
		}
		u.events()
		for _, m := range apps {
			send(t, m.socket, "note")
		}
		if got := u.events(); len(got) != 3 { // ui reports those of a socket that it does not show
			t.Errorf("events %v", got)
		}
	})
}

// TestFullMessageLimit has lists around the largest one that a message holds, byte by byte: each arrives,
// and none is above the limit.
func TestFullMessageLimit(t *testing.T) {
	const (
		limit = 64 << 10
		large = 28 << 10
	)
	for name, c := range map[string]struct {
		opts  socketio.Options
		small int // sockets without data beside the two large ones or in their place
	}{
		"MaxEventBytes": {opts: socketio.Options{MaxEventBytes: limit}},
		"MaxPayload":    {opts: socketio.Options{Engine: engineio.Options{MaxPayload: limit}}},
		// Each record takes its separator from the message; the spare bytes of the envelope hide that of a few.
		"many records": {opts: socketio.Options{MaxEventBytes: limit}, small: 100},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, _, _ := start(t, c.opts, Options{DisableAuth: true, Mode: ModeDevelopment, MaxPayloadBytes: 1000})
				n := serve(t, srv)
				connect := application(t, srv, n, "/")
				data := func(m *member, size int) {
					socketio.SetData(m.socket, map[string]string{"text": strings.Repeat("x", size)})
				}
				for range c.small {
					connect()
				}
				most := limit / 4 // of the data in the last record; the records without data take about 54 KiB
				if c.small == 0 {
					data(connect(), large)
					data(connect(), large)
					most = limit - 2*large
				}
				last := connect()
				complete := func(size int) bool { // or truncated
					t.Helper()
					data(last, size)
					u := n.admin(t)
					u.update()
					defer u.app.close()
					if u.lists != 1 {
						t.Fatalf("no all_sockets with %d bytes of data", size)
					}
					if bytes := len(u.app.messages()[2]) + 1; bytes > limit { // the packet type of Engine.IO
						t.Errorf("all_sockets has %d bytes", bytes)
					}
					return u.view.State == stateComplete
				}
				most = sort.Search(most, func(size int) bool { return !complete(size) }) - 1
				if most < 1000 {
					t.Fatalf("no complete list above %d bytes of data", most)
				}
				for size := most - 20; size <= most+20; size++ {
					if got := complete(size); got != (size <= most) {
						t.Errorf("with %d bytes of data the list is complete: %v", size, got)
					}
				}
			})
		})
	}
}

// TestSmallMessage has a record above what a message of a small Engine.MaxPayload holds: it is reduced
// and not left out.
func TestSmallMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, _, _ := start(t, socketio.Options{Engine: engineio.Options{MaxPayload: 64 << 10}}, Options{DisableAuth: true, Mode: ModeDevelopment, MaxPayloadBytes: 1000})
		n := serve(t, srv)
		m := application(t, srv, n, "/")()
		large := map[string]string{"text": strings.Repeat("x", 100<<10)}
		socketio.SetData(m.socket, large)
		u := n.admin(t)
		u.update()
		if s := u.sockets[string(m.socket.ID())]; s == nil || len(s.Data) != 0 {
			t.Errorf("the socket is shown as %+v", s)
		}
		socketio.SetData(m.socket, large)
		time.Sleep(statsInterval)
		u.update()
		if u.view != (adminView{stateComplete, 2, 2, 0}) {
			t.Errorf("view %+v", u.view)
		}
	})
}

// TestSynchronization ends, connects and changes sockets while the worker encodes all_sockets,
// where RedactData runs.
func TestSynchronization(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		encoding, goOn := make(chan struct{}), make(chan struct{})
		var once sync.Once
		srv, _, _ := start(t, socketio.Options{}, Options{
			DisableAuth: true, Mode: ModeDevelopment, MaxSockets: 4,
			RedactData: func(_ string, data json.RawMessage) json.RawMessage {
				once.Do(func() { close(encoding); <-goOn })
				return data
			},
		})
		n := serve(t, srv)
		connect := application(t, srv, n, "/")
		stays, ends, leaves := connect(), connect(), connect()
		id := func(m *member) string { return string(m.socket.ID()) }
		for _, m := range []*member{stays, ends, leaves} {
			socketio.SetData(m.socket, map[string]int{"a": 1})
		}
		u := n.admin(t)
		<-encoding
		if err := stays.socket.Join("red"); err != nil {
			t.Fatal(err)
		}
		if err := leaves.socket.Join("blue"); err != nil {
			t.Fatal(err)
		}
		if err := leaves.socket.Leave("blue"); err != nil {
			t.Fatal(err)
		}
		refused := connect() // the view is full
		send(t, refused.socket, "refused")
		send(t, ends.socket, "last")
		_ = ends.socket.Disconnect()
		admitted := connect() // in the place of ends
		send(t, admitted.socket, "admitted")
		close(goOn)
		equal(t, u.events(), []string{
			"CONNECT", "config", "all_sockets 4", "server_stats", stateTruncated,
			`event_sent ["last"]`, "-" + id(ends), "+" + id(admitted), `event_sent ["admitted"]`,
		})
		if rooms := u.sockets[id(stays)].Rooms; !slices.Contains(rooms, "red") {
			t.Errorf("rooms %v", rooms)
		}
		if u.view != (adminView{stateTruncated, 4, 5, 0}) {
			t.Errorf("view %+v", u.view)
		}

		// The state stays although there is room now, until the next all_sockets.
		_ = refused.socket.Disconnect()
		time.Sleep(statsInterval)
		equal(t, u.events(), []string{stateTruncated, "server_stats"})
		if u.view != (adminView{stateTruncated, 4, 4, 0}) {
			t.Errorf("view %+v", u.view)
		}
	})
}

// TestQueueOverflow holds the worker in RedactArguments while the sockets of its view go on.
func TestQueueOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held, goOn := make(chan struct{}), make(chan struct{})
		srv, _, log := start(t, socketio.Options{}, Options{
			DisableAuth: true, Mode: ModeDevelopment, QueueRecords: 10,
			RedactArguments: func(_, event string, args parser.Arguments) parser.Arguments {
				if event == "hold" {
					held <- struct{}{}
					<-goOn
				}
				return args
			},
		})
		n := serve(t, srv)
		connect := application(t, srv, n, "/")
		web, other := connect(), connect()
		u := n.admin(t)
		u.events()
		log.take()
		send(t, web.socket, "hold")
		<-held
		for range 12 { // 11 fill the queue and overflow it; nothing is collected then
			send(t, web.socket, "more")
		}
		if err := web.socket.Join("red"); err != nil {
			t.Fatal(err)
		}
		_ = other.socket.Disconnect()
		if got := web.app.messages(); len(got) != 14 { // it has not waited
			t.Errorf("the client of the application got %v", got)
		}
		goOn <- struct{}{}
		equal(t, u.events(), []string{`event_sent ["hold"]`, stateStale})
		if u.view != (adminView{stateStale, 3, 2, 11}) {
			t.Errorf("view %+v", u.view)
		}
		equal(t, log.take(), []string{"WARN admin: queue overflow sid dropped=11 delay=1s"})

		// The view rests for a second, in which the client still gets its statistics.
		time.Sleep(time.Second - time.Nanosecond)
		send(t, web.socket, "unseen")
		if got := u.events(); len(got) != 0 {
			t.Errorf("before the synchronization: %v", got)
		}
		time.Sleep(time.Nanosecond)
		equal(t, u.events(), []string{"all_sockets 2", "server_stats"})
		u.shows(srv)
		if u.view != (adminView{stateComplete, 2, 2, 11}) {
			t.Errorf("view %+v", u.view)
		}
		send(t, web.socket, "seen")
		equal(t, u.events(), []string{`event_sent ["seen"]`})
		time.Sleep(time.Second)
		equal(t, u.events(), []string{"server_stats"}) // two seconds after the admission
		equal(t, log.take(), nil)
	})
}

// TestSynchronizationOverflow overflows the queue while the worker encodes all_sockets, twice. A
// server_stats is due when the worker goes on.
func TestSynchronizationOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		encoding, goOn := make(chan struct{}), make(chan struct{})
		lists := 0
		srv, a, log := start(t, socketio.Options{}, Options{
			DisableAuth: true, Mode: ModeDevelopment, QueueRecords: 10,
			RedactData: func(_ string, data json.RawMessage) json.RawMessage {
				if lists++; lists <= 2 {
					encoding <- struct{}{}
					<-goOn
				}
				return data
			},
		})
		n := serve(t, srv)
		web := application(t, srv, n, "/")()
		socketio.SetData(web.socket, map[string]int{"a": 1})
		u := n.admin(t)
		overflow := func() {
			t.Helper()
			<-encoding
			log.take()
			for range 12 {
				send(t, web.socket, "more")
			}
			time.Sleep(statsInterval)
			goOn <- struct{}{}
		}
		overflow()
		equal(t, u.events(), []string{"CONNECT", "config", "all_sockets 2", "server_stats", stateStale, "server_stats"})
		if u.view != (adminView{stateStale, 2, 2, 11}) {
			t.Errorf("view %+v", u.view)
		}
		equal(t, log.take(), []string{"WARN admin: queue overflow sid dropped=11 delay=1s"})
		overflow()
		equal(t, u.events(), []string{"all_sockets 2", "server_stats", stateStale, "server_stats"})
		if u.view != (adminView{stateStale, 2, 2, 22}) {
			t.Errorf("view %+v", u.view)
		}
		equal(t, log.take(), []string{"WARN admin: queue overflow sid dropped=11 delay=2s"})
		time.Sleep(2 * time.Second)
		u.shows(srv)
		if u.view != (adminView{stateComplete, 2, 2, 22}) || u.lists != 3 {
			t.Errorf("view %+v after %d lists", u.view, u.lists)
		}

		// Close does not wait for the end of the wait.
		(*a.views.Load())[0].overflow()
		synctest.Wait()
		equal(t, log.take(), []string{"WARN admin: queue overflow sid dropped=7 delay=4s"})
		took(t, 0, func() { _ = a.Close() })
		noGoroutine(t)
	})
}

// TestEndedClients has clients that leave while a function of the application is slow. Their workers
// stop there, so that they do not add up above MaxDevelopmentClients.
func TestEndedClients(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 64 << 10
		var calls atomic.Int32
		srv, a, _ := start(t, socketio.Options{MaxEventBytes: limit}, Options{
			DisableAuth: true, Mode: ModeDevelopment, MaxDevelopmentClients: 1, MaxPayloadBytes: 1000,
			RedactData: func(_ string, data json.RawMessage) json.RawMessage {
				calls.Add(1)
				time.Sleep(time.Second)
				return data
			},
		})
		n := serve(t, srv)
		connect := application(t, srv, n, "/")
		root, err := srv.Namespace(bg, "/")
		if err != nil {
			t.Fatal(err)
		}
		large := false
		if err := root.Use(func(_ context.Context, s *socketio.Socket, _ json.RawMessage) error {
			socketio.SetData(s, map[string]int{"a": 1})
			if large { // the UI does not get the socket, so nothing is sent for it
				return s.Join(socketio.Room(strings.Repeat("x", limit/2)))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for range 5 {
			connect()
		}
		ended := func(want int32) {
			t.Helper()
			time.Sleep(time.Second)
			synctest.Wait()
			if got := calls.Swap(0); got != want || a.observed() || a.marks() != 0 {
				t.Errorf("%d calls, want %d; the server is observed: %v, by %d clients", got, want, a.observed(), a.marks())
			}
		}
		for range 10 { // while all_sockets is encoded
			c := n.connect(t)
			c.send("0/admin,")
			c.close()
			ended(1)
		}

		large = true
		connect()
		u := n.admin(t)
		time.Sleep(time.Minute)
		if u.update(); u.view != (adminView{stateTruncated, 6, 7, 0}) {
			t.Fatalf("view %+v", u.view)
		}
		calls.Store(0)
		for range 5 {
			connect()
		}
		u.app.close() // while the first of five connections is encoded
		ended(1)
	})
}

// TestTruncatedView has more sockets than the view, which some are left out of by the snapshot or
// because they connect later. No packet tells anything about these, but for the numbers.
func TestTruncatedView(t *testing.T) {
	const limit = 3
	// truncated has one or two admin clients and the clients of the application, the last of which are
	// not in the views.
	truncated := func(t *testing.T, srv *socketio.Server, a *Admin, n *network, admins []*ui, apps []*member, seen int) {
		t.Helper()
		connected := len(admins) + len(apps)
		shown := func() []string {
			var ids []string
			for _, m := range apps[:seen] {
				ids = append(ids, string(m.socket.ID()))
			}
			for _, u := range admins {
				for id, s := range u.sockets {
					if s.Namespace == "/admin" && !slices.Contains(ids, id) {
						ids = append(ids, id)
					}
				}
			}
			slices.Sort(ids)
			return ids
		}
		want := adminView{State: stateTruncated, Shown: limit, Connected: connected}
		for _, u := range admins {
			u.events()
			if u.view != want {
				t.Errorf("view %+v, want %+v", u.view, want)
			}
			if ids := slices.Sorted(maps.Keys(u.sockets)); !slices.Equal(ids, shown()) {
				t.Errorf("the view has %v, want %v", ids, shown())
			}
			own := 0
			for _, s := range u.sockets {
				if s.Namespace == "/admin" && s.Data["adminView"] != nil {
					own++
				} else if s.Namespace == "/admin" && len(s.Data) != 0 {
					t.Errorf("the data of another admin client is %s", s.Data)
				}
			}
			if own != 1 {
				t.Errorf("%d sockets have an adminView", own)
			}
		}

		// Every kind of change, of all sockets of the application.
		for i, m := range apps {
			if err := m.socket.Join("red", "blue"); err != nil {
				t.Fatal(err)
			}
			if err := m.socket.Leave("blue"); err != nil {
				t.Fatal(err)
			}
			socketio.SetData(m.socket, map[string]int{"n": i})
			send(t, m.socket, "note", fmt.Sprint(i))
			m.app.send(fmt.Sprintf(`2["answer",%d]`, i))
			n.upgrade(m.app)
		}
		var events []string
		for i := range seen {
			events = append(events, fmt.Sprintf(`event_sent ["note","%d"]`, i), fmt.Sprintf(`event_received ["answer",%d]`, i))
		}
		for _, u := range admins {
			equal(t, u.events(), events)
			for i, m := range apps[:seen] {
				s := u.sockets[string(m.socket.ID())]
				if s.Transport != "websocket" || string(s.Data["n"]) != fmt.Sprint(i) || !slices.Contains(s.Rooms, "red") || slices.Contains(s.Rooms, "blue") {
					t.Errorf("the socket %d is shown as %+v", i, s)
				}
			}
		}

		// A number is sent with the statistics, which have the counts of the server.
		last := apps[len(apps)-1]
		_ = last.socket.Disconnect()
		want.Connected--
		for _, u := range admins {
			equal(t, u.events(), nil)
		}
		time.Sleep(statsInterval)
		for _, u := range admins {
			equal(t, u.events(), []string{stateTruncated, "server_stats"})
			if u.view != want {
				t.Errorf("view %+v, want %+v", u.view, want)
			}
			messages := u.app.messages()
			stats := parseStats(t, messages[len(messages)-1])
			if !slices.Equal(stats.Namespaces, []namespace{{"/", len(apps) - 1}, {"/admin", len(admins)}}) || stats.ClientsCount != connected {
				t.Errorf("statistics %+v", stats)
			}
		}

		// The next all_sockets has the state too, and a place is free only then.
		_ = apps[0].socket.Disconnect()
		want.Connected--
		for _, u := range admins {
			equal(t, u.events(), []string{"-" + string(apps[0].socket.ID())})
		}
		for _, v := range *a.views.Load() {
			v.overflow()
		}
		time.Sleep(firstWait)
		want.Shown, want.Dropped = min(limit, want.Connected), 7
		if want.Connected <= limit {
			want.State = stateComplete
		}
		for _, u := range admins {
			got := u.events()
			equal(t, got[len(got)-2:], []string{fmt.Sprintf("all_sockets %d", want.Shown), "server_stats"})
			if u.view != want {
				t.Errorf("view %+v, want %+v", u.view, want)
			}
		}
	}

	t.Run("by the snapshot", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, a, log := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment, MaxSockets: limit})
			log.take()
			n := serve(t, srv)
			connect := applicationOver(t, srv, "/", n.poll)
			apps := []*member{connect(), connect(), connect(), connect(), connect()}
			u := n.admin(t)
			equal(t, u.events(), []string{"CONNECT", "config", "all_sockets 3", "server_stats"})
			equal(t, log.take(), []string{"INFO admin: login sid remote_addr by=none", "WARN admin: view truncated sid shown=3 connected=6"})
			slices.SortStableFunc(apps, func(x, y *member) int { // the snapshot is in no order
				rank := func(m *member) int {
					if u.sockets[string(m.socket.ID())] != nil {
						return 0
					}
					return 1
				}
				return rank(x) - rank(y)
			})
			truncated(t, srv, a, n, []*ui{u}, apps, 2)
			apps[4].never(t, u)
		})
	})
	t.Run("by a connection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv, a, log := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment, MaxSockets: limit})
			n := serve(t, srv)
			connect := applicationOver(t, srv, "/", n.poll)
			admins := []*ui{n.admin(t), nil}
			synctest.Wait()
			admins[1] = n.admin(t)
			synctest.Wait()
			apps := []*member{connect()}
			for _, u := range admins {
				u.events()
			}
			log.take()
			apps = append(apps, connect()) // the first one that has no place
			for _, u := range admins {
				equal(t, u.events(), []string{stateTruncated}) // at once
			}
			equal(t, log.take(), slices.Repeat([]string{"WARN admin: view truncated sid shown=3 connected=4"}, 2))
			apps = append(apps, connect())
			time.Sleep(statsInterval)
			truncated(t, srv, a, n, admins, apps, 1)
			for _, u := range admins {
				apps[2].never(t, u)
			}
		})
	})
}

// TestTruncatedRecord: a view that is truncated again and again gives one record for its connection.
func TestTruncatedRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, log := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment, MaxSockets: 2})
		n := serve(t, srv)
		connect := application(t, srv, n, "/")
		connect()
		connect()
		count := func() (n int) {
			synctest.Wait()
			for _, line := range log.take() {
				if strings.HasPrefix(line, "WARN admin: view truncated") {
					n++
				}
			}
			return n
		}
		u := n.admin(t)
		if n := count(); n != 1 {
			t.Errorf("%d records after the first synchronization", n)
		}
		for range 3 {
			(*a.views.Load())[0].overflow()
			time.Sleep(maxWait)
		}
		if n := count(); n != 0 {
			t.Errorf("%d more records", n)
		}
		if u.update(); u.lists != 4 || u.view.State != stateTruncated {
			t.Errorf("%d lists, view %+v", u.lists, u.view)
		}
		n.admin(t)
		if n := count(); n != 1 {
			t.Errorf("%d records for another client", n)
		}
	})
}

// never checks that no packet has the ID of m.
func (m *member) never(t *testing.T, u *ui) {
	t.Helper()
	for _, text := range u.app.messages() {
		if strings.Contains(text, string(m.socket.ID())) {
			t.Errorf("the UI got %s", text)
		}
	}
}

// overflow drops the queue, as a record without room does, and seven records.
func (v *view) overflow() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.dropped += 7
	v.overflowed = time.Now()
	v.rest()
	v.signal()
}

// TestDelay has the waits of overflows by the time since the last synchronization was completed.
func TestDelay(t *testing.T) {
	w := &worker{completed: time.Unix(1000, 0)}
	for i, x := range []struct{ since, want time.Duration }{
		{-time.Second, 1 * time.Second}, // the first one, during a synchronization
		{0, 2 * time.Second},
		{-time.Hour, 4 * time.Second},
		{maxWait - 1, 8 * time.Second},
		{0, 16 * time.Second},
		{0, 32 * time.Second},
		{0, time.Minute},
		{0, time.Minute},
		{maxWait - 1, time.Minute},
		{maxWait, time.Second},
		{0, 2 * time.Second},
		{time.Hour, time.Second},
		{time.Hour, time.Second},
	} {
		if got := w.delay(w.completed.Add(x.since)); got != x.want {
			t.Errorf("the wait %d is %v, want %v", i, got, x.want)
		}
	}
}

// TestDelayOfHeldWorker has an overflow 30 s after a synchronization that the worker finds a minute later:
// the wait is that of the overflow, twice the one before, and not a first one again.
func TestDelayOfHeldWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held, goOn := make(chan struct{}), make(chan struct{})
		srv, a, log := start(t, socketio.Options{}, Options{
			DisableAuth: true, Mode: ModeDevelopment, QueueRecords: 10,
			RedactArguments: func(_, event string, args parser.Arguments) parser.Arguments {
				if event == "hold" {
					held <- struct{}{}
					<-goOn
				}
				return args
			},
		})
		n := serve(t, srv)
		web := application(t, srv, n, "/")()
		n.admin(t)
		synctest.Wait()
		(*a.views.Load())[0].overflow()
		time.Sleep(firstWait + 30*time.Second)
		synctest.Wait()
		log.take()
		send(t, web.socket, "hold")
		<-held
		for range 12 {
			send(t, web.socket, "more")
		}
		time.Sleep(maxWait)
		goOn <- struct{}{}
		synctest.Wait()
		equal(t, log.take(), []string{"WARN admin: queue overflow sid dropped=11 delay=2s"})
	})
}

// TestStaleStatistics has a tick of the timer while the view rests.
func TestStaleStatistics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, _ := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment})
		n := serve(t, srv)
		connect := application(t, srv, n, "/")
		web := connect()
		u := n.admin(t)
		time.Sleep(1500 * time.Millisecond)
		u.events()
		for _, v := range *a.views.Load() { // as an overflow, whose cause does not matter here
			v.overflow()
		}
		equal(t, u.events(), []string{stateStale})
		web.app.close()
		time.Sleep(500 * time.Millisecond)
		equal(t, u.events(), []string{stateStale, "server_stats"})
		if u.view != (adminView{stateStale, 2, 1, 7}) {
			t.Errorf("view %+v", u.view)
		}
		time.Sleep(500 * time.Millisecond)
		equal(t, u.events(), []string{"all_sockets 1", "server_stats"})
	})
}

// TestFlowControl sends more to an admin client than its session can hold while it does not poll.
func TestFlowControl(t *testing.T) {
	for name, limits := range map[string]socketio.Options{
		"groups": {OutboundQueueGroups: 16},
		"bytes":  {OutboundQueueBytes: 128 << 10, MaxEventBytes: 64 << 10},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, _, log := start(t, limits, Options{DisableAuth: true, Mode: ModeDevelopment, MaxPayloadBytes: 32 << 10})
				n := serve(t, srv)
				connect := application(t, srv, n, "/")
				var apps []*member
				for range 8 {
					apps = append(apps, connect())
				}
				p := open(t, srv)
				p.send("40/admin,")
				if got := p.next(); !strings.HasPrefix(got, "40/admin,") {
					t.Fatalf("got %s", got)
				}
				synctest.Wait() // the worker has its snapshot, and nobody polls
				text := strings.Repeat("x", 10<<10)
				for i := range 80 {
					web := apps[i%len(apps)]
					web.app.send(fmt.Sprintf(`2["note",%d,%q]`, i, text))
				}
				var got []string
				begun := time.Now()
				for len(got) < 80 && !t.Failed() && time.Since(begun) < time.Minute {
					m := p.next()
					if m == "2" {
						p.send("3")
					}
					if strings.HasPrefix(m, `42/admin,["event_received"`) {
						got = append(got, m)
					}
				}
				if len(got) != 80 {
					t.Errorf("%d events, want 80", len(got))
				}
				for i, m := range got {
					if !strings.Contains(m, fmt.Sprintf(`["note",%d,`, i)) {
						t.Errorf("event %d is %.80s", i, m)
					}
				}
				for _, line := range log.take() {
					if strings.Contains(line, "overflow") {
						t.Errorf("record %s", line)
					}
				}
			})
		})
	}
}

// TestSharedSession has an admin client and one of the application on a session that nobody polls. The
// worker leaves half of the outbound bytes for the application.
func TestSharedSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const budget = 256 << 10
		srv, a, _ := start(t, socketio.Options{OutboundQueueBytes: budget, MaxEventBytes: budget / 2}, Options{DisableAuth: true, Mode: ModeDevelopment, MaxPayloadBytes: 32 << 10})
		n := serve(t, srv)
		web := application(t, srv, n, "/")()
		shared, err := srv.Namespace(bg, "/shared")
		if err != nil {
			t.Fatal(err)
		}
		p := open(t, srv)
		p.send("40/admin,")
		for !p.isStats(p.next()) { // the last one of the synchronization: then the worker follows
		}
		p.send("40/shared,")
		synctest.Wait()
		text := strings.Repeat("x", 8<<10)
		for i := range 2 * budget / len(text) {
			web.app.send(fmt.Sprintf(`2["note",%d,%q]`, i, text))
		}
		large := parser.Arguments{Values: []json.RawMessage{quote(strings.Repeat("y", budget/2-1<<10))}}
		result, err := shared.To().SendPacket(bg, event(t, "large", large))
		if err != nil || result.LocalRecipients != 1 || a.marks() != 1 {
			t.Errorf("%d recipients (%v), %d admin clients: the worker has filled the session", result.LocalRecipients, err, a.marks())
		}
	})
}

// TestStalledClient has clients that stop reading during a write, or only stop polling. No socket
// of the application waits for them.
func TestStalledClient(t *testing.T) {
	for name, c := range map[string]struct {
		stall  func(*testing.T, *socketio.Server, *network) // connects an admin client that stalls
		reason engineio.CloseReason
		within time.Duration
	}{
		"during a write": {func(t *testing.T, _ *socketio.Server, n *network) {
			c := n.stalled(t)
			write(t, c, 4, "0/admin,")
		}, engineio.CloseTransportError, 10 * time.Second},
		"without a poll": {func(t *testing.T, srv *socketio.Server, _ *network) {
			p := open(t, srv)
			p.send("40/admin,")
			p.next()
		}, engineio.ClosePingTimeout, 80 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				closed := make(map[engineio.CloseReason]time.Duration)
				srv, a, _ := start(t, socketio.Options{OutboundQueueGroups: 64, Engine: engineio.Options{Hooks: &engineio.Hooks{
					SessionClose: func(_ context.Context, _ engineio.SessionInfo, reason engineio.CloseReason, _ error, d time.Duration) {
						mu.Lock()
						defer mu.Unlock()
						closed[reason] = d
					},
				}}}, Options{DisableAuth: true, Mode: ModeDevelopment, QueueRecords: 50})
				n := serve(t, srv)
				web := application(t, srv, n, "/")()
				c.stall(t, srv, n)
				synctest.Wait()
				if a.marks() != 1 {
					t.Fatalf("%d clients", a.marks())
				}
				start := time.Now()
				for i := range 200 {
					send(t, web.socket, "note", fmt.Sprint(i))
					if i%10 == 0 {
						synctest.Wait() // the client of the application reads all
					}
				}
				if d := time.Since(start); d != 0 || len(web.app.messages()) != 201 {
					t.Errorf("the application waited for %v and its client got %d messages", d, len(web.app.messages()))
				}
				time.Sleep(c.within)
				synctest.Wait()
				mu.Lock()
				defer mu.Unlock()
				if d, ok := closed[c.reason]; !ok || d > c.within || len(closed) != 1 {
					t.Errorf("sessions ended as %v, want %s within %v", closed, c.reason, c.within)
				}
				noGoroutine(t)
				if a.observed() {
					t.Error("the server is still observed")
				}
			})
		})
	}
}

// TestClientChurn connects and ends admin clients, the first and the last one among them, while
// sockets connect, join, leave and end. The UI of those that stay shows the state of the server.
func TestClientChurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, _ := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment, MaxDevelopmentClients: 100, QueueRecords: 1 << 20, QueueBytes: 1 << 30})
		root, err := srv.Namespace(bg, "/")
		if err != nil {
			t.Fatal(err)
		}
		const workers = 4
		var connected [workers]chan *socketio.Socket
		for i := range connected {
			connected[i] = make(chan *socketio.Socket, 1)
		}
		if err := root.Use(func(_ context.Context, s *socketio.Socket, payload json.RawMessage) error {
			var p struct{ Worker int }
			if err := json.Unmarshal(payload, &p); err != nil {
				return err
			}
			connected[p.Worker] <- s
			return s.Join("early")
		}); err != nil {
			t.Fatal(err)
		}
		n := serve(t, srv)
		for range 15 {
			var churn sync.WaitGroup
			var rest [workers]*app
			for i := range workers {
				churn.Go(func() {
					for k := range 6 {
						c := n.connect(t)
						c.write(frame.String, fmt.Sprintf(`0{"worker":%d}`, i))
						s := <-connected[i]
						_ = s.Join("red", "blue") // the socket can end before each step
						_ = s.Leave("red")
						socketio.SetData(s, map[string]int{"k": k})
						_ = s.SendPacket(bg, event(t, "note", parser.Arguments{}))
						_ = s.Join("red")
						runtime.Gosched()
						switch {
						case k == 5: // stays
							rest[i] = c
						case k%2 == 0:
							_ = s.Disconnect()
						default:
							_ = c.conn.Close()
						}
					}
				})
			}
			leaves := n.admin(t)
			stays := n.admin(t)
			churn.Go(func() { _ = leaves.app.conn.Close() })
			churn.Wait()
			late := n.admin(t)
			synctest.Wait()
			stays.shows(srv)
			late.shows(srv)
			for _, u := range []*ui{stays, late} {
				if u.lists != 1 || u.view.State != stateComplete {
					t.Errorf("%d synchronizations, view %+v", u.lists, u.view)
				}
				u.app.close()
			}
			for _, c := range rest {
				c.close()
			}
			if a.observed() || a.marks() != 0 {
				t.Errorf("observed %v, %d clients", a.observed(), a.marks())
			}
		}
		noGoroutine(t)
		kept := 0 // the server has ended the sockets of some clients, and not their sessions
		a.counts.sessions.Range(func(_, _ any) bool { kept++; return true })
		if kept != srv.Count() {
			t.Errorf("the transports of %d sessions are kept, %d are open", kept, srv.Count())
		}
	})
}

// TestAttachAfterClose attaches a view when the server has begun to end, which a worker can meet between
// the CONNECT packet and its first snapshot.
func TestAttachAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, a, _ := start(t, socketio.Options{}, Options{DisableAuth: true, Mode: ModeDevelopment})
		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
		v := newView(a.cfg, a.transport)
		if err := a.attach(v); !errors.Is(err, socketio.ErrNamespaceClosed) {
			t.Errorf("attach: %v", err)
		}
		a.detach(v) // as run does
		if a.observed() {
			t.Error("the view is still there")
		}
	})
}

// TestDevelopmentClose closes the module while a worker runs a function of the application, and
// has one that ends its goroutine.
func TestDevelopmentClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held, goOn := make(chan struct{}), make(chan struct{})
		srv, a, _ := start(t, socketio.Options{}, Options{
			DisableAuth: true, Mode: ModeDevelopment,
			RedactArguments: func(_, event string, args parser.Arguments) parser.Arguments {
				switch event {
				case "hold":
					held <- struct{}{}
					<-goOn
				case "exit":
					runtime.Goexit()
				}
				return args
			},
		})
		n := serve(t, srv)
		web := application(t, srv, n, "/")()
		u := n.admin(t)
		u.events()
		send(t, web.socket, "exit")
		equal(t, u.events(), []string{"DISCONNECT"})
		noGoroutine(t)

		u = n.admin(t)
		u.events()
		send(t, web.socket, "hold")
		<-held
		closed := false
		go func() { _ = a.Close(); closed = true }()
		synctest.Wait()
		if closed || a.marks() != 0 {
			t.Errorf("Close has returned: %v, with %d clients", closed, a.marks())
		}
		close(goOn)
		synctest.Wait()
		if !closed || a.observed() {
			t.Errorf("Close has returned: %v, the server is observed: %v", closed, a.observed())
		}
		equal(t, u.events(), []string{"DISCONNECT"})
		noGoroutine(t)
		send(t, web.socket, "after")
	})
}
