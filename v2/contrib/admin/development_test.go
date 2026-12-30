package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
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
func (n *network) admin(t *testing.T) *ui {
	t.Helper()
	u := &ui{t: t, app: n.connect(t)}
	u.app.write(frame.String, "0/admin,")
	return u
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
		c := n.connect(t)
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
			v.mu.Lock()
			v.dropped += 7
			v.rest()
			v.mu.Unlock()
			v.signal()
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
