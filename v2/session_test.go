package socketio

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

var bg = context.Background()

func TestSession(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		root, chat := f.namespace("/"), f.namespace("/chat")
		p := f.dial(tr)

		p.send("0/missing,")
		require.Equal(t, `4/missing,{"message":"Invalid namespace"}`, p.next())
		s := f.connect(p, "/")
		require.Equal(t, []Room{s.ID()}, root.adapter.SocketRooms(s.ID()), "the room named by the ID")
		require.True(t, s.Connected())
		require.WithinDuration(t, time.Now(), s.created, waitFor)

		p.send(`0/chat,{"token":"ignored"}`)
		id := ackedID(t, "0/chat,", p.next())
		c := f.socket(f.session(p.conn.ID()), "/chat")
		require.Equal(t, id, c.ID())
		require.NotEqual(t, s.ID(), c.ID())
		require.Nil(t, chat.adapter.SocketRooms(s.ID()))

		// The namespace is that of the socket, and a group stays together.
		pkt := event(`["file",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]`, []byte("one"), []byte("two"))
		pkt.Namespace = "/other"
		require.NoError(t, c.SendPacket(bg, pkt))
		pkt.Attachments[0][0] = 'X' // the queue holds a copy
		require.NoError(t, s.SendPacket(bg, event(`["plain"]`)))
		require.Equal(t, `52-/chat,["file",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]+one+two`, p.next())
		require.Equal(t, `2["plain"]`, p.next())

		p.send(`37[]`) // nothing waits for it
		p.send("1")
		f.endedFor(s, "client namespace disconnect")
		require.True(t, c.Connected(), "a DISCONNECT ends its own namespace only")
		require.NotEqual(t, s.ID(), f.connect(p, "/").ID(), "a new CONNECT gets a new socket")

		require.NoError(t, p.conn.Close())
		f.endedFor(c, "transport close")
		require.Equal(t, []string{
			"WARN socketio: unhandled error nsp=/missing err=Invalid namespace",
			"DEBUG socketio: packet dropped nsp=/ type=ACK",
		}, f.log.all())
	})

	t.Run("name in the record is bounded", func(t *testing.T) {
		f := start(t, Options{})
		p := f.dial(nil)
		p.send("0/" + strings.Repeat("é", 4096) + ",")
		require.Contains(t, p.next(), "Invalid namespace")
		require.Equal(t, []string{
			"WARN socketio: unhandled error nsp=/" + strings.Repeat("é", 127) + " err=Invalid namespace",
		}, f.logged(1))

		name := "/" + strings.Repeat("é", 4096)
		p.send("2" + name + `,["dropped"]`)
		p.send("1" + name + ",")
		require.Equal(t, "closed", p.next())
		require.Eventually(t, func() bool { return len(f.log.all()) == 3 }, waitFor, time.Millisecond)
		cut := "/" + strings.Repeat("é", 127)
		require.Equal(t, []string{
			"DEBUG socketio: packet dropped nsp=" + cut + " type=EVENT",
			"WARN socketio: unhandled error nsp=" + cut + " err=" + errNotConnected.Error(),
		}, f.log.all()[1:])
	})

	t.Run("engine reasons", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p, s := f.connectPoller()
		p.post("2") // a client sends no PING
		f.endedFor(s, "transport error")
		require.Empty(t, f.log.all(), "Engine.IO logs its own causes")

		f = start(t, Options{Engine: engineio.Options{PingInterval: time.Second, PingTimeout: time.Second}})
		f.namespace("/")
		_, s = f.connectPoller() // it gets no PONG
		f.endedFor(s, "ping timeout")
		require.Empty(t, f.log.all(), "Engine.IO logs its own causes")
	})
}

type contextKey struct{}

// TestSessionContext: the context of a socket has the values of the handshake request, ends
// with the socket and not with the request.
func TestSessionContext(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		returned := make(chan struct{}, 64)
		f := start(t, Options{}, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ctx, cancel := context.WithTimeout(context.WithValue(r.Context(), contextKey{}, "value"), waitFor)
				h.ServeHTTP(w, r.WithContext(ctx))
				cancel()
				returned <- struct{}{}
			})
		})
		f.namespace("/")
		f.namespace("/b")
		p := f.dial(tr)
		receive(t, returned)
		s, b := f.connect(p, "/"), f.connect(p, "/b")

		require.Equal(t, "value", s.Context().Value(contextKey{}))
		_, bounded := s.Context().Deadline()
		require.False(t, bounded, "the deadline of the request")
		require.NoError(t, s.Context().Err())
		require.Equal(t, "yes", s.ses.conn.HandshakeRequest().Header.Get("X-Test"))

		require.NoError(t, s.Disconnect())
		require.ErrorIs(t, s.Context().Err(), context.Canceled)
		require.NoError(t, b.Context().Err(), "the socket of another namespace")
		require.NoError(t, b.ses.ctx.Err())
		require.NoError(t, p.conn.Close())
		receive(t, b.Context().Done())
		receive(t, b.ses.ctx.Done())
	})

	for name, s := range map[string]*Socket{"nil": nil, "zero": {}} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, s.Context().Err(), context.Canceled)
			require.False(t, s.Connected())
			require.NoError(t, s.Disconnect())
			require.ErrorIs(t, s.SendPacket(bg, event(`["a"]`)), ErrSocketClosed)
		})
	}
}

func TestDisconnect(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		f.namespace("/")
		f.namespace("/b")
		p := f.dial(tr)
		s, b := f.connect(p, "/"), f.connect(p, "/b")
		for range 3 {
			require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		}
		require.NoError(t, s.Disconnect())
		require.False(t, s.Connected())
		f.endedFor(s, "server namespace disconnect")
		require.ErrorIs(t, s.SendPacket(bg, event(`["late"]`)), ErrSocketClosed)
		require.NoError(t, s.Disconnect(), "a second Disconnect")
		for range 3 {
			require.Equal(t, `2["last"]`, p.next())
		}
		require.Equal(t, "1", p.next())

		// A CONNECT on reading the DISCONNECT is accepted, many times on one session.
		for range 100 {
			next := f.connect(p, "/")
			require.NoError(t, next.Disconnect())
			require.Equal(t, "1", p.next())
		}
		require.NoError(t, b.SendPacket(bg, event(`["other"]`)))
		require.Equal(t, `2/b,["other"]`, p.next(), "the session stays open")
		require.Empty(t, f.log.all())
	})

	t.Run("full queue", func(t *testing.T) {
		const groups = 5
		f := start(t, Options{OutboundQueueGroups: groups})
		f.namespace("/")
		p, s := f.connectPoller()
		want := make([]string, 0, groups+1)
		for i := range groups {
			require.NoError(t, s.SendPacket(bg, event(fmt.Sprintf(`["n",%d]`, i))))
			want = append(want, fmt.Sprintf(`42["n",%d]`, i))
		}
		require.NoError(t, s.Disconnect())
		require.Equal(t, append(want, "41"), p.poll())
		require.Equal(t, http.StatusOK, p.post("40"))
		ackedID(t, "40", p.poll()[0])
	})

	// The client ends the namespace and connects again while Disconnect is held in the
	// adapter. A Node client ignores the ack of that CONNECT when it reads the DISCONNECT of
	// the server first, so its DISCONNECT counts as one for a free namespace: the session
	// closes, and no socket is left without a client.
	t.Run("paused", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			held, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			a := &watchedAdapter{delAll: func() {
				once.Do(func() { close(held); <-release })
			}}
			f := start(t, Options{Adapter: a.factory})
			n := f.namespace("/")
			f.namespace("/b")
			p := f.dial(tr)
			s, b := f.connect(p, "/"), f.connect(p, "/b")
			done := make(chan struct{})
			go func() { defer close(done); _ = s.Disconnect() }()
			receive(t, held)
			sent := make(chan struct{})
			go func() { defer close(sent); p.send("1"); p.send("0") }()
			f.waitStack("(*session).read", "(*Socket).end") // the reader has the DISCONNECT
			require.Same(t, s, f.socket(s.ses, "/"), "the namespace is released before its farewell is queued")
			close(release)
			got := p.next()
			if got == "1" { // written before the reader closed the session
				got = p.next()
			}
			require.Equal(t, "closed", got, "the CONNECT is not answered")
			receive(t, done)
			receive(t, sent)
			f.endedFor(b, "parse error")
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Equal(t, "server namespace disconnect", s.reason, "the first cause")
			adapter := n.adapter.(*watchedAdapter)
			adapter.mu.Lock()
			defer adapter.mu.Unlock()
			require.Empty(t, adapter.sids, "a server socket without a client")
			require.Eventually(t, func() bool { return len(f.log.all()) == 1 }, waitFor, time.Millisecond)
			require.Equal(t, "WARN socketio: unhandled error nsp=/ err="+errNotConnected.Error(), f.log.all()[0])
		})
	})

	t.Run("cancelled after it left its rooms", func(t *testing.T) {
		var s *Socket
		var connected atomic.Bool
		a := &watchedAdapter{delAll: func() { connected.Store(s.Connected()) }}
		f := start(t, Options{Adapter: a.factory})
		n := f.namespace("/")
		s = f.connect(f.dial(nil), "/")
		require.NoError(t, s.Disconnect())
		require.True(t, connected.Load(), "the context ended while the socket was in its rooms")
		require.Nil(t, n.adapter.SocketRooms(s.ID()))
	})

	// The release and the DISCONNECT are one step: while the DISCONNECT waits for the lock
	// of the queue, no other goroutine sees the session.
	t.Run("one step", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		s := f.connect(f.dial(nil), "/")
		unlock := f.lock(&s.ses.out.mu)
		done := make(chan struct{})
		go func() { defer close(done); _ = s.Disconnect() }()
		f.waitStack("(*outbound).settle(")
		free := s.ses.mu.TryLock()
		if free {
			s.ses.mu.Unlock()
		}
		unlock()
		receive(t, done)
		require.False(t, free, "the session was free between the release and the DISCONNECT")
	})

	// A packet is accepted and queued in one step, which Disconnect waits for.
	t.Run("after an accepted packet", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		unlock := f.lock(&s.ses.out.mu)
		sent := make(chan error, 1)
		go func() { sent <- s.SendPacket(bg, event(`["accepted"]`)) }()
		f.waitStack("(*outbound).push(")
		free := s.mu.TryLock()
		if free {
			s.mu.Unlock()
		}
		unlock()
		require.False(t, free, "Disconnect could queue the DISCONNECT before the packet")
		require.NoError(t, s.Disconnect())
		require.NoError(t, receive(t, sent))
		require.Equal(t, `2["accepted"]`, p.next())
		require.Equal(t, "1", p.next())
	})

	// Both sides end the namespace at once, over and over: the client always gets the
	// DISCONNECT of a socket, when there is one, before the ack of the next.
	t.Run("crossing", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			f.namespace("/")
			p := f.dial(tr)
			s := f.connect(p, "/")
			for range 200 {
				done := make(chan struct{})
				go func() { defer close(done); _ = s.Disconnect() }()
				p.send(`2["crossing"]`)
				receive(t, done)
				require.Equal(t, "1", p.next())
				p.send(`2["late"]`)
				s = f.connect(p, "/")
			}
		})
	})

	// Senders race Disconnect: whatever was accepted precedes the DISCONNECT.
	t.Run("accepted packets precede it", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p := f.dial(nil)
		for range 50 {
			s := f.connect(p, "/")
			var accepted atomic.Int32
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					for s.SendPacket(bg, event(`["x"]`)) == nil {
						accepted.Add(1)
					}
				})
			}
			require.NoError(t, s.Disconnect())
			wg.Wait()
			got := int32(0)
			for p.next() != "1" {
				got++
			}
			require.Equal(t, accepted.Load(), got)
		}
	})
}

// TestPacketWithoutSocket covers the free and the connected rows of ROADMAP 2.3, Packets by
// state.
func TestPacketWithoutSocket(t *testing.T) {
	const violation = "WARN socketio: unhandled error nsp=/ err="
	tests := []struct {
		name    string
		connect []string // sent first; each gets an answer
		send    string
		record  string // of the packet
		open    bool   // the session stays open
	}{
		{"EVENT first", nil, `2["a"]`, violation + errBeforeConnect.Error(), false},
		{"ACK first", nil, `31[]`, violation + errBeforeConnect.Error(), false},
		{"DISCONNECT first", nil, `1`, violation + errBeforeConnect.Error(), false},
		{"CONNECT_ERROR first", nil, `4{"message":"a"}`, violation + errBeforeConnect.Error(), false},
		{"EVENT for a free namespace", []string{"0/b,"}, `2["a"]`, "DEBUG socketio: packet dropped nsp=/ type=EVENT", true},
		{"ACK for a free namespace", []string{"0/b,"}, `31[]`, "DEBUG socketio: packet dropped nsp=/ type=ACK", true},
		{"EVENT after a refused CONNECT", []string{"0/missing,"}, `2["a"]`, "DEBUG socketio: packet dropped nsp=/ type=EVENT", true},
		{"DISCONNECT for a free namespace", []string{"0/b,"}, `1`, violation + errNotConnected.Error(), false},
		{"CONNECT_ERROR for a free namespace", []string{"0/b,"}, `4{"message":"a"}`, violation + errConnectError.Error(), false},
		{"CONNECT for a connected namespace", []string{"0/b,", "0"}, `0`, violation + errConnected.Error(), false},
		{"CONNECT_ERROR for a connected namespace", []string{"0/b,", "0"}, `4{"message":"a"}`, violation + errConnectError.Error(), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			overTransports(t, func(t *testing.T, tr transport.Transport) {
				f := start(t, Options{})
				f.namespace("/")
				f.namespace("/b")
				p := f.dial(tr)
				require.Eventually(t, func() bool { return f.srv.engine.Count() == 1 }, waitFor, time.Millisecond)
				for _, c := range tt.connect {
					p.send(c)
					p.next()
				}
				p.send(tt.send)
				if tt.open {
					p.send("0/after,")
					require.Contains(t, p.next(), "4/after,")
				} else {
					require.Equal(t, "closed", p.next())
					require.Eventually(t, func() bool { return f.srv.engine.Count() == 0 }, waitFor, time.Millisecond)
				}
				require.Eventually(t, func() bool {
					n := 0
					for _, r := range f.log.all() {
						if r == tt.record {
							n++
						}
					}
					return n == 1
				}, waitFor, time.Millisecond, "records %v", f.log.all())
			})
		})
	}

	t.Run("reason of every socket", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			f.namespace("/")
			f.namespace("/b")
			p := f.dial(tr)
			s, b := f.connect(p, "/"), f.connect(p, "/b")
			p.send("0")
			require.Equal(t, "closed", p.next())
			f.endedFor(s, "parse error")
			f.endedFor(b, "parse error")
			require.Equal(t, "parse error", s.ses.conn.CloseReason())
		})
	})
}

func TestOutboundLimits(t *testing.T) {
	const overflow = "WARN socketio: unhandled error nsp=/ err=socketio: write buffer full"

	t.Run("reported once", func(t *testing.T) {
		for range 20 {
			f := start(t, Options{OutboundQueueGroups: 4})
			f.namespace("/")
			f.namespace("/b")
			p := f.poller()
			p.post("40", "40/b,")
			for got := 0; got < 2; {
				got += len(p.poll())
			}
			ses := f.session(p.sid)
			f.queued(ses, 0)
			s, b := f.socket(ses, "/"), f.socket(ses, "/b")
			var full, closed, accepted atomic.Int32
			var wg sync.WaitGroup
			begin := make(chan struct{})
			for range 16 {
				wg.Go(func() {
					<-begin
					switch err := s.SendPacket(bg, event(`["x"]`)); {
					case err == nil:
						accepted.Add(1)
					case errors.Is(err, ErrWriteBufferFull):
						full.Add(1)
					case errors.Is(err, ErrSocketClosed):
						closed.Add(1)
					}
				})
			}
			close(begin)
			wg.Wait()
			require.Equal(t, [3]int32{4, 1, 11}, [3]int32{accepted.Load(), full.Load(), closed.Load()})
			f.endedFor(s, "write buffer full")
			f.endedFor(b, "write buffer full")
			require.Equal(t, "forced close", ses.conn.CloseReason())
			require.Equal(t, []string{overflow}, f.log.all())
			status, _ := p.get()
			require.Equal(t, http.StatusBadRequest, status, "the queue is discarded, without a DISCONNECT")
		}
	})

	t.Run("bytes", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			const budget = controlBytes + 100 // the CONNECT reserves its answer
			f := start(t, Options{OutboundQueueBytes: budget})
			f.namespace("/")
			p := f.dial(tr)
			s := f.connect(p, "/")
			f.queued(s.ses, 0)
			pkt := event(`["b",{"_placeholder":true,"num":0}]`, make([]byte, budget-len(`51-["b",{"_placeholder":true,"num":0}]`)))
			require.NoError(t, s.SendPacket(bg, pkt), "a group of exactly the budget")
			require.Contains(t, p.next(), `51-["b"`)
			f.queued(s.ses, 0) // its budget is back
			pkt.Attachments[0] = append(pkt.Attachments[0], 0)
			require.ErrorIs(t, s.SendPacket(bg, pkt), ErrWriteBufferFull)
			require.Equal(t, "closed", p.next())
			f.endedFor(s, "write buffer full")
			require.Equal(t, []string{overflow}, f.log.all())
		})
	})

	t.Run("counted until written", func(t *testing.T) {
		q := newOutbound(2, 10)
		require.NoError(t, q.push(group{size: 4}))
		require.NoError(t, q.push(group{size: 6}))
		taken := q.take(pollingBody)
		require.Len(t, taken, 2)
		require.Equal(t, [2]int{2, 10}, [2]int{q.count, q.bytes})
		require.ErrorIs(t, q.push(group{volatile: true}), ErrVolatileDropped, "messages are being written")
		require.NoError(t, q.push(group{}))
		require.NoError(t, q.reserve(0), "the messages being written take no place")
		require.ErrorIs(t, q.push(group{}), ErrWriteBufferFull, "two more are the limit")
		require.Equal(t, [3]int{2, 1, 10}, [3]int{q.count, q.kept, q.bytes}, "those being written, and a reservation")
		q.settle(1, 0)
		q.done(taken, false)
		require.Equal(t, [3]int{}, [3]int{q.count, q.kept, q.bytes})

		q = newOutbound(2, 10)
		require.NoError(t, q.push(group{size: 4}))
		require.NoError(t, q.push(group{size: 6}))
		taken = q.take(pollingBody)
		q.done(taken, true)
		require.Equal(t, [2]int{0, 0}, [2]int{q.count, q.bytes})
		require.NoError(t, q.push(group{size: 10}))
		require.True(t, q.unsent())
		q.take(0)
		require.True(t, q.unsent(), "a message being written")
		require.ErrorIs(t, q.push(group{size: 1}), ErrWriteBufferFull, "its bytes count")
		require.False(t, q.unsent(), "closed")

		q = newOutbound(2, 10)
		require.NoError(t, q.push(group{size: 1}))
		q.seal()
		taken = q.take(0)
		require.False(t, q.finish(), "a message being written")
		require.True(t, q.unsent())
		q.done(taken, true)
		require.False(t, q.unsent(), "written")
	})

	// The queue does not keep a message that the writer has taken, and a writer that is held
	// in a write does not keep the messages behind it.
	t.Run("memory", func(t *testing.T) {
		q := newOutbound(3, 10)
		for i := range 3 {
			require.NoError(t, q.push(group{text: []byte{byte('a' + i)}, size: 1}))
		}
		array := q.groups
		taken := q.take(0)
		require.Equal(t, []group{{}, {text: []byte("b"), size: 1}, {text: []byte("c"), size: 1}}, array)
		require.NotSame(t, &array[0], &taken[0])
		require.Equal(t, []group{{text: []byte("a"), size: 1}}, taken)

		q.close()
		require.False(t, q.wait(), "nothing is left to write")
		require.Empty(t, q.take(0))
		require.Nil(t, q.groups)
		q.done(taken, true)
		require.Equal(t, [2]int{0, 0}, [2]int{q.count, q.bytes})
	})

	t.Run("answers of the server", func(t *testing.T) {
		for nsp, named := range map[string]string{"/b": " nsp=/b", "/missing": ""} { // no namespace of that name
			f := start(t, Options{OutboundQueueGroups: 1})
			f.namespace("/")
			f.namespace("/b")
			p, s := f.connectPoller()
			require.NoError(t, s.SendPacket(bg, event(`["x"]`)))
			p.post("40" + nsp + ",")
			f.endedFor(s, "write buffer full")
			require.Eventually(t, func() bool { return len(f.log.all()) == 1 }, waitFor, time.Millisecond)
			require.Equal(t, "WARN socketio: unhandled error"+named+" err=socketio: write buffer full", f.log.all()[0])
		}
	})

	t.Run("one message", func(t *testing.T) {
		f := start(t, Options{MaxEventBytes: 128, MaxAttachments: 1})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		require.ErrorIs(t, s.SendPacket(bg, event(`["`+strings.Repeat("x", 128)+`"]`)), ErrMessageTooLarge)
		two := event(`["x",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]`, nil, nil)
		require.ErrorIs(t, s.SendPacket(bg, two), ErrTooManyAttachments)
		id := uint64(1)
		withID := event(`["x"]`)
		withID.ID = &id
		require.ErrorIs(t, s.SendPacket(bg, withID), parser.ErrInvalid)
		require.ErrorIs(t, s.SendPacket(bg, parser.Packet{Type: parser.Disconnect}), parser.ErrInvalid)
		ended, cancel := context.WithCancel(bg)
		cancel()
		require.ErrorIs(t, s.SendPacket(ended, event(`["x"]`)), context.Canceled)
		require.NoError(t, s.SendPacket(bg, event(`["ok"]`)), "the socket goes on")
		require.Equal(t, `2["ok"]`, p.next())
		require.Empty(t, f.log.all(), "the caller has the errors")
	})

	// A message that MaxEventBytes admits and the engine does not carry is refused, over
	// polling too, and the session goes on. The limit is the one that the engine applies, so a
	// message of exactly the limit arrives.
	t.Run("over Engine.MaxPayload", func(t *testing.T) {
		text := func(n int) parser.Packet { // an envelope of n bytes
			return event(`["` + strings.Repeat("x", n-len(`2[""]`)) + `"]`)
		}
		binary := func(n int) parser.Packet {
			return event(`["b",{"_placeholder":true,"num":0}]`, make([]byte, n))
		}
		ws := func(limit int) *websocket.Transport { return &websocket.Transport{MaxPayload: limit} }
		list := func(ts ...transport.Transport) engineio.Options {
			return engineio.Options{Transports: append([]transport.Transport{&polling.Transport{}}, ts...)}
		}
		both := list(ws(2048))
		both.MaxPayload = 1024
		tests := []struct {
			name     string
			fallback int // websocket.Default.MaxPayload
			engine   engineio.Options
			limit    int
		}{
			{"Engine.MaxPayload", 0, engineio.Options{MaxPayload: 512}, 512},
			{"of the transport", 0, list(ws(768)), 768},
			{"Engine.MaxPayload before the transport", 0, both, 1024},
			{"the last of two transports", 0, list(ws(512), ws(1024)), 1024},
			{"websocket.Default", 640, engineio.Options{}, 640},
			{"a list without websocket.Default", 640, list(ws(1024)), 1024},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				overTransports(t, func(t *testing.T, tr transport.Transport) {
					before := websocket.Default.MaxPayload
					defer func() { websocket.Default.MaxPayload = before }()
					websocket.Default.MaxPayload = tt.fallback
					f := start(t, Options{Engine: tt.engine})
					f.namespace("/")
					p := f.dial(tr)
					s := f.connect(p, "/")
					require.ErrorIs(t, s.SendPacket(bg, text(tt.limit)), ErrMessageTooLarge)
					require.ErrorIs(t, s.SendPacket(bg, binary(tt.limit+1)), ErrMessageTooLarge)
					require.NoError(t, s.SendPacket(bg, text(tt.limit-1)))
					require.Len(t, p.next(), tt.limit-1)
					require.NoError(t, s.SendPacket(bg, binary(tt.limit)))
					require.Greater(t, len(p.next()), tt.limit)
					require.True(t, s.Connected())
					require.Empty(t, f.log.all(), "the caller has the errors")
				})
			})
		}
	})

	t.Run("limit of the engine", func(t *testing.T) {
		before := websocket.Default.MaxPayload
		defer func() { websocket.Default.MaxPayload = before }()
		own := struct{ *websocket.Transport }{&websocket.Transport{MaxPayload: 512}}
		for _, tt := range []struct {
			name     string
			fallback int
			engine   engineio.Options
			limit    int
		}{
			{"defaults", 0, engineio.Options{}, 1 << 20},
			{"raised websocket.Default", 2 << 20, engineio.Options{}, 2 << 20},
			{"zero transport", 2 << 20, engineio.Options{Transports: []transport.Transport{&websocket.Transport{}}}, 1 << 20},
			{"no websocket", 512, engineio.Options{Transports: []transport.Transport{&polling.Transport{MaxPayload: 256}}}, 1 << 20},
			{"another type after a websocket.Transport", 0,
				engineio.Options{Transports: []transport.Transport{&websocket.Transport{MaxPayload: 256}, own}}, 1 << 20},
		} {
			websocket.Default.MaxPayload = tt.fallback
			require.Equal(t, tt.limit, largestMessage(&tt.engine), tt.name)
		}
	})

	// The server does not know the limit of a transport of another type.
	t.Run("refused by the transport", func(t *testing.T) {
		own := struct{ *websocket.Transport }{&websocket.Transport{MaxPayload: 512}}
		f := start(t, Options{Engine: engineio.Options{Transports: []transport.Transport{own}}})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		require.NoError(t, s.SendPacket(bg, event(`["`+strings.Repeat("x", 512)+`"]`)))
		require.Equal(t, "closed", p.next())
		f.endedFor(s, "transport error")
		require.Eventually(t, func() bool { return len(f.log.all()) == 1 }, waitFor, time.Millisecond)
		require.Equal(t, "WARN socketio: unhandled error err="+websocket.ErrTooLarge.Error(), f.log.all()[0])
	})

	t.Run("websocket takes one message at a time", func(t *testing.T) {
		f, g := startGated(t, Options{})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		f.queued(s.ses, 0)
		reopen := g.shut()
		defer reopen()
		for range 3 {
			require.NoError(t, s.SendPacket(bg, event(`["x"]`)))
		}
		f.writing(s.ses, 2)
		reopen()
		for range 3 {
			require.Equal(t, `2["x"]`, p.next())
		}
	})
}

// TestOutboundInFlight: the writer has taken all that was queued, the client has read it, and the
// write has not returned. The messages of that write take no place in the queue any more, so what
// the client sends on reading them is answered, but their bytes still count.
func TestOutboundInFlight(t *testing.T) {
	type client struct {
		s    *Socket
		send func(text string)
		next func() string
		read func(n int) // returns when the client has read n messages of the write that is held
	}
	const sent = `2["sent"]`
	clients := map[string]struct {
		taken int // the most messages that one write has
		open  func(f *fixture) client
	}{
		"polling": {4, func(f *fixture) client {
			p, s := f.connectPoller()
			var got []string
			return client{s, func(text string) { require.Equal(f.t, http.StatusOK, p.post("4"+text)) }, func() string {
				if len(got) == 0 {
					got = p.poll()
				}
				next := got[0][1:]
				got = got[1:]
				return next
			}, func(n int) {
				// The server reads no other request from the connection whose response is held.
				own := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
				resp, err := own.Get(p.url)
				require.NoError(f.t, err)
				body, err := io.ReadAll(resp.Body)
				require.NoError(f.t, err)
				require.NoError(f.t, resp.Body.Close())
				require.Equal(f.t, strings.TrimSuffix(strings.Repeat("4"+sent+"\x1e", n), "\x1e"), string(body))
			}}
		}},
		"websocket": {1, func(f *fixture) client {
			p := f.dial(nil)
			s := f.connect(p, "/")
			f.queued(s.ses, 0)
			return client{s, func(text string) { p.send(text) }, p.next, func(n int) {
				for range n {
					require.Equal(f.t, sent, p.next())
				}
			}}
		}},
	}
	// state is what counts in the queue: the messages being written, those that wait, the
	// reservations and the bytes.
	state := func(ses *session) [4]int {
		q := ses.out
		q.mu.Lock()
		defer q.mu.Unlock()
		return [4]int{q.count - len(q.groups), len(q.groups), q.kept, q.bytes}
	}
	for name, tt := range clients {
		for _, answer := range []string{"CONNECT", "acknowledgement", "OnConnect"} {
			for _, over := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/over=%t", name, answer, over), func(t *testing.T) {
					limit, reserved := tt.taken, 0
					if answer == "OnConnect" {
						limit, reserved = limit+1, 1
					}
					f, g := startGated(t, Options{OutboundQueueGroups: limit, ConnectTimeout: time.Hour})
					root, other := f.namespace("/"), f.namespace("/b")
					require.NoError(t, ask.Handle(root, func(_ context.Context, _ *Socket, v string) (string, error) { return v, nil }))
					c := tt.open(f)
					ses := c.s.ses
					var pending *Socket
					h := newHold(t)
					if reserved > 0 {
						f.onConnect(other, h.run)
						c.send("0/b,")
						pending = h.next()
					}
					before := state(ses)[3]
					reached, release := g.hold(t, nil)
					for range tt.taken {
						require.NoError(t, c.s.SendPacket(bg, event(sent[1:])))
					}
					bytes := before + tt.taken*len(sent)
					c.read(tt.taken)
					receive(t, reached)
					require.Equal(t, [4]int{tt.taken, 0, reserved, bytes}, state(ses), "the queue was full until the write")

					require.NoError(t, news.Emit(bg, c.s.Volatile(), "dropped"))
					require.Equal(t, [4]int{tt.taken, 0, reserved, bytes}, state(ses), "a volatile message behind a write")
					written := make(chan struct{})
					ses.out.flush(written)
					select {
					case <-written:
						t.Fatal("Flush does not wait for the write")
					default:
					}

					var want []string
					switch answer {
					case "CONNECT":
						c.send("0/b,")
						want = []string{`0/b,{"sid":`}
					case "acknowledgement":
						c.send(`21["ask","q"]`)
						want = []string{`31[null,"q"]`}
					default:
						want = []string{`0/b,{"sid":`}
						for range limit - reserved {
							require.NoError(t, pending.SendPacket(bg, event(`["held"]`)))
							want = append(want, `2/b,["held"]`)
						}
						h.let(nil)
					}
					require.Eventually(t, func() bool {
						now := state(ses)
						return now[1] == len(want) && now[2] == 0
					}, waitFor, time.Millisecond, "the answer is not queued")
					for len(want) < limit {
						require.NoError(t, c.s.SendPacket(bg, event(`["more"]`)))
						want = append(want, `2["more"]`)
					}
					waits := 0
					ses.out.mu.Lock()
					for _, g := range ses.out.groups {
						waits += g.size
					}
					ses.out.mu.Unlock()
					require.Equal(t, [4]int{tt.taken, limit, 0, tt.taken*len(sent) + waits}, state(ses), "the bytes of the write count")

					if over {
						require.ErrorIs(t, c.s.SendPacket(bg, event(`["over"]`)), ErrWriteBufferFull)
						f.endedFor(c.s, "write buffer full")
						release()
						f.returned(ses)
						return
					}
					release()
					receive(t, written)
					for _, w := range want {
						require.Contains(t, c.next(), w)
					}
					f.returned(ses)
					require.True(t, c.s.Connected())
					require.Empty(t, f.log.all())
				})
			}
		}

		// A write that fails returns what it has taken, too.
		t.Run(name+"/failed write", func(t *testing.T) {
			f, g := startGated(t, Options{OutboundQueueGroups: tt.taken})
			f.namespace("/")
			c := tt.open(f)
			reached, release := g.hold(t, errors.New("lost"))
			for range tt.taken {
				require.NoError(t, c.s.SendPacket(bg, event(sent[1:])))
			}
			polled := make(chan struct{})
			go func() {
				defer close(polled)
				if name == "polling" {
					if resp, err := http.Get(f.url + "?EIO=4&transport=polling&sid=" + c.s.ses.conn.ID()); err == nil {
						_ = resp.Body.Close()
					}
				}
			}()
			receive(t, reached)
			require.Equal(t, [4]int{tt.taken, 0, 0, tt.taken * len(sent)}, state(c.s.ses))
			release()
			receive(t, polled)
			f.endedFor(c.s, "transport error")
			f.returned(c.s.ses)
		})
	}

	// An upgrade begins during the write of a polling body and waits for it. What is queued
	// meanwhile goes over the new connection.
	t.Run("upgrade", func(t *testing.T) {
		const taken = 4
		f, g := startGated(t, Options{OutboundQueueGroups: taken})
		f.namespace("/")
		c := clients["polling"].open(f)
		ses := c.s.ses
		reached, release := g.hold(t, nil)
		for range taken {
			require.NoError(t, c.s.SendPacket(bg, event(sent[1:])))
		}
		c.read(taken)
		receive(t, reached)
		p := &poller{t: t, url: f.url, sid: ses.conn.ID()}
		ws := p.websocket(f)
		control := func(pt packet.Type, data string) {
			w, err := ws.NextWriter(frame.String, pt)
			require.NoError(t, err)
			_, err = io.WriteString(w, data)
			require.NoError(t, err)
			require.NoError(t, w.Close())
		}
		read := func() (packet.Type, string) {
			_, pt, r, err := ws.NextReader()
			require.NoError(t, err)
			b, err := io.ReadAll(r)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			return pt, string(b)
		}
		control(packet.PING, "probe")
		pt, _ := read()
		require.Equal(t, packet.PONG, pt)
		control(packet.UPGRADE, "")
		for i := range taken {
			require.NoError(t, c.s.SendPacket(bg, event(fmt.Sprintf(`["after",%d]`, i))))
		}
		now := state(ses)
		require.Equal(t, []int{taken, taken}, now[:2])
		release()
		for i := range taken {
			pt, text := read()
			require.Equal(t, packet.MESSAGE, pt)
			require.Equal(t, fmt.Sprintf(`2["after",%d]`, i), text)
		}
		f.returned(ses)
		require.True(t, c.s.Connected())
	})
}

func TestPollingBatch(t *testing.T) {
	big := []byte(strings.Repeat("b", 1000<<10)) // 1.3 MiB in base64
	small := func(i int) parser.Packet {
		return event(fmt.Sprintf(`["n",%d,"%s"]`, i, strings.Repeat("x", 2048)))
	}

	t.Run("whole groups within the limit", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p, s := f.connectPoller()
		const before, after = 600, 20
		for i := range before {
			require.NoError(t, s.SendPacket(bg, small(i)))
		}
		require.NoError(t, s.SendPacket(bg, event(`["big",{"_placeholder":true,"num":0}]`, big)))
		for i := range after {
			require.NoError(t, s.SendPacket(bg, small(before+i)))
		}
		next, alone := 0, false
		for next < before+after {
			status, body := p.get()
			require.Equal(t, http.StatusOK, status)
			got := strings.Split(body, "\x1e")
			if strings.HasPrefix(got[0], `451-["big"`) {
				require.Len(t, got, 2, "a larger group goes alone, with its attachment")
				require.Equal(t, before, next)
				alone = true
				continue
			}
			require.LessOrEqual(t, len(body), 1<<20-1<<10, "no room for a control packet at the default limit of a client")
			for _, m := range got {
				require.True(t, strings.HasPrefix(m, fmt.Sprintf(`42["n",%d,`, next)), "message %d", next)
				next++
			}
			if next < before {
				require.Greater(t, len(body)+2100, pollingBody, "the response is not full")
			}
		}
		require.True(t, alone)
	})

	t.Run("default Go client", func(t *testing.T) {
		gate := make(chan struct{}, 1) // holds a token while the polls of the client pass
		gate <- struct{}{}
		f := start(t, Options{}, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Query().Has("sid") {
					select {
					case <-gate:
						gate <- struct{}{}
					case <-r.Context().Done():
						return
					}
				}
				h.ServeHTTP(w, r)
			})
		})
		f.namespace("/")
		p := f.dial(&polling.Transport{})
		s := f.connect(p, "/")
		<-gate
		const count = 600 // 1.2 MiB
		queued := 0
		for i := range count {
			require.NoError(t, s.SendPacket(bg, small(i)))
			queued += len(small(i).Data)
		}
		require.Greater(t, queued, 1200<<10)
		gate <- struct{}{}
		for i := range count {
			require.True(t, strings.HasPrefix(p.next(), fmt.Sprintf(`2["n",%d,`, i)), "message %d", i)
		}
		require.True(t, s.Connected())
	})

	// The size that take computes is the size that the payload codec writes.
	t.Run("size", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p, s := f.connectPoller()
		var groups []group
		for _, pkt := range []parser.Packet{
			event(`["a"]`),
			event(`["b",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]`, []byte("1234"), nil),
			event(`["é"]`),
		} {
			g, err := encodeGroup(pkt, parser.Limits{})
			require.NoError(t, err)
			groups = append(groups, g)
			require.NoError(t, s.SendPacket(bg, pkt))
		}
		want := len(groups) - 1
		for i := range groups {
			want += groups[i].polled()
		}
		_, body := p.get()
		require.Len(t, body, want)
	})
}

func TestInboundLimits(t *testing.T) {
	x := func(n int) string { return strings.Repeat("x", n) }
	tests := []struct {
		name        string
		text        string
		attachments []string
		err         error
	}{
		{"envelope", `2["` + x(64) + `"]`, nil, ErrMessageTooLarge},
		{"envelope over the limit of the read", `2["` + x(4096) + `"]`, nil, ErrMessageTooLarge},
		{"attachments", `52-["a",{"_placeholder":true,"num":0}]`, []string{x(20), x(20)}, ErrMessageTooLarge},
		{"number of attachments", `53-["a",{"_placeholder":true,"num":0}]`, nil, ErrTooManyAttachments},
		{"attachment timeout", `51-["a",{"_placeholder":true,"num":0}]`, nil, parser.ErrAttachmentTimeout},
		{"text inside a binary message", `51-["a",{"_placeholder":true,"num":0}]`, nil, parser.ErrUnexpectedFrame},
		{"malformed", `2{"a"`, nil, parser.ErrInvalid},
		{"placeholder", `51-["a",{"_placeholder":true,"num":1}]`, nil, parser.ErrAttachments},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			overTransports(t, func(t *testing.T, tr transport.Transport) {
				opts := Options{MaxEventBytes: 64, MaxAttachments: 2}
				if errors.Is(tt.err, parser.ErrAttachmentTimeout) {
					opts.AttachmentTimeout = 50 * time.Millisecond
				}
				f := start(t, opts)
				f.namespace("/")
				p := f.dial(tr)
				s := f.connect(p, "/")
				p.send(tt.text, tt.attachments...)
				if errors.Is(tt.err, parser.ErrUnexpectedFrame) {
					p.send(`2["b"]`) // before the attachment
				}
				require.Equal(t, "closed", p.next())
				f.endedFor(s, "parse error")
				require.Eventually(t, func() bool { return len(f.log.all()) == 1 }, waitFor, time.Millisecond)
				require.Contains(t, f.log.all()[0], "WARN socketio: unhandled error err="+tt.err.Error())
			})
		})
	}

	t.Run("within the limits", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{MaxEventBytes: 64, MaxAttachments: 2, AttachmentTimeout: time.Hour})
			f.namespace("/")
			p := f.dial(tr)
			s := f.connect(p, "/")
			for range 3 {
				p.send(`52-["a",{"_placeholder":true,"num":0}]`, x(20), x(5))
			}
			require.Eventually(t, func() bool { return len(f.log.all()) == 3 }, waitFor, time.Millisecond)
			require.True(t, s.Connected())
		})
	})

	// Each message stops its timer. The time is that of a bubble.
	inBubble(t, "timer of a complete message", Options{AttachmentTimeout: time.Second}, func(t *testing.T, _ *Server, w *Wire, sockets [2]*Socket) {
		for range 3 {
			w.Send(`452-["a",{"_placeholder":true,"num":0}]`)
			time.Sleep(time.Second - time.Millisecond)
			w.Send("bMQ==\x1ebMg==")
		}
		time.Sleep(3 * time.Second)
		require.True(t, sockets[0].Connected())
		w.Send(`451-["a",{"_placeholder":true,"num":0}]`)
		time.Sleep(time.Second)
		synctest.Wait()
		require.False(t, sockets[0].Connected(), "the timer of an incomplete message")
	})

	// 64 levels with the array of the event. The limit has no option.
	t.Run("depth", func(t *testing.T) {
		nested := func(name string, levels int) string {
			return `["` + name + `",` + strings.Repeat("[", levels-1) + strings.Repeat("]", levels)
		}
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			n := f.namespace("/")
			names := make(chan string, 1)
			f.raw(n, func(_ context.Context, _ *Socket, e RawEvent) error { names <- e.Name; return nil })
			p := f.dial(tr)
			s := f.connect(p, "/")
			p.send("2" + nested("within", 64))
			require.Equal(t, "within", receive(t, names))
			require.ErrorIs(t, s.SendPacket(bg, event(nested("over", 65))), parser.ErrDepth)
			require.NoError(t, s.SendPacket(bg, event(nested("within", 64))), "the session goes on")
			require.Equal(t, "2"+nested("within", 64), p.next())
			p.send("2" + nested("over", 65))
			require.Equal(t, "closed", p.next())
			f.endedFor(s, "parse error")
			require.Equal(t, []string{"WARN socketio: unhandled error err=" + parser.ErrDepth.Error()}, f.logged(1))
		})
	})

	// The queues have the size of the largest event, which an idle session takes and sends.
	t.Run("largest event of the queues", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			const size = 16 << 10 // the CONNECT reserves 8 KiB for its answer
			f := start(t, Options{MaxEventBytes: size, HandlerQueueBytes: size, OutboundQueueBytes: size})
			n := f.namespace("/")
			names := make(chan string, 1)
			f.raw(n, func(_ context.Context, _ *Socket, e RawEvent) error { names <- e.Name; return nil })
			p := f.dial(tr)
			s := f.connect(p, "/")
			f.queued(s.ses, 0)
			largest := `["` + x(size-len(`2[""]`)) + `"]`
			p.send("2" + largest)
			require.Len(t, receive(t, names), size-len(`2[""]`))
			require.NoError(t, s.SendPacket(bg, event(largest)))
			require.Equal(t, "2"+largest, p.next())
			require.ErrorIs(t, s.SendPacket(bg, event(largest[:2]+"x"+largest[2:])), ErrMessageTooLarge)
			require.True(t, s.Connected())
		})
	})

	t.Run("largest MaxEventBytes", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{MaxEventBytes: math.MaxInt, MaxAttachments: math.MaxInt, AttachmentTimeout: math.MaxInt64,
				OutboundQueueGroups: math.MaxInt, OutboundQueueBytes: math.MaxInt, Engine: engineio.Options{MaxPayload: math.MaxInt}})
			f.namespace("/")
			p := f.dial(tr)
			s := f.connect(p, "/")
			p.send(`51-["a",{"_placeholder":true,"num":0}]`, "attachment")
			require.NoError(t, s.SendPacket(bg, event(`["b",{"_placeholder":true,"num":0}]`, []byte("one"))))
			require.Equal(t, `51-["b",{"_placeholder":true,"num":0}]+one`, p.next())
			require.Eventually(t, func() bool { return len(f.log.all()) == 1 }, waitFor, time.Millisecond)
			require.Equal(t, []string{`WARN socketio: unhandled error nsp=/ err=socketio: no handler for the event "a"`}, f.log.all())
		})
	})

	// The reader takes no more of a message than the parser needs to reject it.
	t.Run("read of a message", func(t *testing.T) {
		message := strings.NewReader(strings.Repeat("x", 4096))
		ses := &session{srv: &Server{opts: Options{MaxEventBytes: 64}}, conn: oneMessage{r: message}}
		_, data, r, err := ses.next()
		require.NoError(t, err)
		require.Len(t, data, 65)
		require.NoError(t, r.Close())
	})

	// A message that its connection holds in one piece is lent, not read into a second buffer,
	// and its reader is open until the caller has used it.
	t.Run("message held by the connection", func(t *testing.T) {
		held := &heldMessage{data: []byte(strings.Repeat("x", 4096))}
		ses := &session{srv: &Server{opts: Options{MaxEventBytes: 64}}, conn: oneMessage{held: held}}
		_, data, r, err := ses.next()
		require.NoError(t, err)
		require.Len(t, data, 65)
		require.Same(t, &held.data[0], &data[0])
		require.False(t, held.closed)
		require.NoError(t, r.Close())
		require.True(t, held.closed)

		held = &heldMessage{data: []byte("2[]")}
		ses = &session{srv: &Server{opts: Options{MaxEventBytes: math.MaxInt}}, conn: oneMessage{held: held}}
		_, data, _, err = ses.next()
		require.NoError(t, err)
		require.Equal(t, "2[]", string(data))
	})
}

// heldMessage is the reader of a message that its connection holds, as those of package
// engineio are.
type heldMessage struct {
	io.Reader
	data   []byte
	closed bool
}

func (m *heldMessage) PacketData() []byte { return m.data }
func (m *heldMessage) Close() error       { m.closed = true; return nil }

// oneMessage is a connection with one message to read.
type oneMessage struct {
	engineConn
	r    io.Reader
	held *heldMessage
}

func (c oneMessage) NextReader() (frame.Type, io.ReadCloser, error) {
	if c.held != nil {
		return frame.String, c.held, nil
	}
	return frame.String, io.NopCloser(c.r), nil
}

func heapInUse() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// TestStalledPeer: a peer that stops reading holds the budget of its session and no more,
// and the message over the budget closes the session and frees it.
func TestStalledPeer(t *testing.T) {
	// budget is the default. The allocator rounds the size of a message up, here by a
	// quarter at most.
	const budget, allowed, freed = 8 << 20, 8<<20*5/4 + 1<<20, 1 << 20
	stalls := map[string]func(f *fixture, g *gate) (s *Socket, reopen func()){
		"websocket": func(f *fixture, g *gate) (*Socket, func()) {
			s := f.connect(f.dial(nil), "/")
			f.queued(s.ses, 0)
			return s, g.shut()
		},
		"polling": func(f *fixture, _ *gate) (*Socket, func()) {
			_, s := f.connectPoller()
			return s, func() {}
		},
	}
	payloads := map[string]parser.Packet{
		"text":        event(`["t","` + strings.Repeat("x", 32<<10) + `"]`),
		"attachments": event(`["b",{"_placeholder":true,"num":0}]`, make([]byte, 100<<10)),
	}
	for name, stall := range stalls {
		for kind, pkt := range payloads {
			t.Run(name+" "+kind, func(t *testing.T) {
				f, gate := startGated(t, Options{})
				f.namespace("/")
				s, reopen := stall(f, gate)
				defer reopen()
				size := 0
				g, err := encodeGroup(pkt, parser.Limits{})
				require.NoError(t, err)
				size = g.size
				before := heapInUse()
				queued := func() int {
					s.ses.out.mu.Lock()
					defer s.ses.out.mu.Unlock()
					return s.ses.out.bytes
				}
				for queued()+size <= budget {
					require.NoError(t, s.SendPacket(bg, pkt))
				}
				grown := heapInUse() - before
				t.Logf("%d bytes queued, heap grown by %d", queued(), grown)
				require.LessOrEqual(t, grown, int64(allowed))
				require.Greater(t, grown, int64(budget/2), "the measurement misses the queue")

				require.ErrorIs(t, s.SendPacket(bg, pkt), ErrWriteBufferFull)
				f.endedFor(s, "write buffer full")
				require.Eventually(t, func() bool { return heapInUse()-before < freed }, waitFor, 10*time.Millisecond)
				runtime.KeepAlive(s) // the application can hold a socket that has ended
			})
		}
	}

	// The memory of what is written is free while the session goes on with a queue that
	// never gets empty.
	t.Run("written", func(t *testing.T) {
		const size, queued = 100 << 10, 70
		f := start(t, Options{})
		f.namespace("/")
		p, s := f.connectPoller()
		http.DefaultClient.CloseIdleConnections()
		before := heapInUse()
		for range queued {
			require.NoError(t, s.SendPacket(bg, event(`["b",{"_placeholder":true,"num":0}]`, make([]byte, size))))
		}
		left := queued
		for left > 7 {
			for _, m := range p.poll() {
				if strings.HasPrefix(m, "451-") {
					left--
				}
			}
			f.queued(s.ses, left)
		}
		require.Positive(t, left)
		http.DefaultClient.CloseIdleConnections()
		require.Eventually(t, func() bool { return heapInUse()-before < int64(left*size+freed) }, waitFor, 10*time.Millisecond)
		runtime.KeepAlive(s)
	})
}

// cutConn is a connection of the server whose writes fail once cut is set.
type cutConn struct {
	net.Conn
	cut atomic.Bool
}

func (c *cutConn) Write(b []byte) (int, error) {
	if c.cut.Load() {
		return 0, errors.New("the connection is cut")
	}
	return c.Conn.Write(b)
}

// cutHijacker gives a websocket handshake a cutConn, which it sends to conns.
type cutHijacker struct {
	http.ResponseWriter
	conns chan<- *cutConn
}

func (w cutHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := w.ResponseWriter.(http.Hijacker).Hijack()
	if err != nil {
		return nil, nil, err
	}
	c := &cutConn{Conn: conn}
	w.conns <- c
	return c, rw, nil
}

// TestFailedWriteOfOneClient: a websocket write that fails ends the session of its client only, and the
// next message to another client arrives. The sizes are those with which connections share the writers of
// the websocket library; a pool gives no guarantee which one it returns, so there are several rounds.
func TestFailedWriteOfOneClient(t *testing.T) {
	conns := make(chan *cutConn, 1)
	f := start(t, Options{}, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { h.ServeHTTP(cutHijacker{w, conns}, r) })
	})
	f.namespace("/")
	// message returns an event that is a websocket message of size bytes.
	message := func(size int) parser.Packet {
		return event(`["` + strings.Repeat("a", size-len(`42[""]`)) + `"]`)
	}
	for round := range 20 {
		cut := f.dial(nil)
		conn := receive(t, conns)
		healthy := f.dial(nil)
		receive(t, conns)
		first, second := f.connect(cut, "/"), f.connect(healthy, "/")

		conn.cut.Store(true)
		require.NoError(t, first.SendPacket(bg, message(65532)))
		f.endedFor(first, "transport error")
		require.NoError(t, second.SendPacket(bg, message(40000)))
		require.Equal(t, 40000-1, len(healthy.next()), "round %d: the message to the healthy client", round)
	}
}

func TestServerEnd(t *testing.T) {
	shutdown := func(f *fixture, ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() { done <- f.srv.Shutdown(ctx) }()
		return done
	}
	draining := func(t *testing.T, ses *session) {
		t.Helper()
		require.Eventually(t, func() bool {
			ses.mu.Lock()
			defer ses.mu.Unlock()
			return ses.state == sessionDraining
		}, waitFor, time.Millisecond)
	}

	t.Run("Shutdown over polling", func(t *testing.T) {
		f := start(t, Options{AttachmentTimeout: 20 * time.Millisecond})
		f.namespace("/")
		f.namespace("/b")
		p, s := f.connectPoller()
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		done := shutdown(f, bg)
		f.endedFor(s, "server shutting down")
		draining(t, s.ses)
		require.ErrorIs(t, s.SendPacket(bg, event(`["late"]`)), ErrSocketClosed)

		// Nothing that arrives is answered or ends the drain.
		for _, packets := range []string{"40/b,", "40/missing,", "41", `42["a"]`, "4malformed", `451-["a",{"_placeholder":true,"num":0}]`} {
			require.Equal(t, http.StatusOK, p.post(packets), packets)
		}
		time.Sleep(40 * time.Millisecond) // the attachment timer has passed
		select {
		case err := <-done:
			t.Fatalf("Shutdown returned %v before the queue was sent", err)
		default:
		}
		require.Equal(t, []string{`42["last"]`}, p.poll(), "no DISCONNECT and no answer")
		require.NoError(t, receive(t, done))
		require.Equal(t, "server shutting down", s.ses.conn.CloseReason())
		require.Empty(t, f.log.all())
		require.NoError(t, f.srv.Shutdown(bg))
	})

	t.Run("Shutdown over websocket", func(t *testing.T) {
		f, g := startGated(t, Options{})
		f.namespace("/")
		f.namespace("/b")
		p := f.dial(nil)
		s := f.connect(p, "/")
		f.queued(s.ses, 0)
		reopen := g.shut()
		defer reopen()
		const count = 120 // 6 MiB, more than the buffers of the connection
		payload := strings.Repeat("x", 50<<10)
		for i := range count {
			require.NoError(t, s.SendPacket(bg, event(fmt.Sprintf(`["%d%s"]`, i, payload))))
		}
		f.writing(s.ses, count-1) // nothing has left the server
		done := shutdown(f, bg)
		draining(t, s.ses)
		read := g.read.Load()
		p.send("0/b,")
		p.send("1")
		// Two frames with 6 bytes of header and mask: the close must find no unread data, or
		// it resets the connection.
		sent := int64(len("40/b,") + len("41") + 2*6)
		require.Eventually(t, func() bool { return g.read.Load() == read+sent }, waitFor, time.Millisecond)
		reopen()
		for i := range count {
			require.True(t, strings.HasPrefix(p.next(), fmt.Sprintf(`2["%dx`, i)), "message %d", i)
		}
		require.Equal(t, "closed", p.next())
		require.NoError(t, receive(t, done))
		f.endedFor(s, "server shutting down")
	})

	// The last message is being written and nothing is queued behind it.
	t.Run("Shutdown during a write", func(t *testing.T) {
		f, g := startGated(t, Options{})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		f.queued(s.ses, 0)
		reopen := g.shut()
		defer reopen()
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		f.writing(s.ses, 0)
		done := shutdown(f, bg)
		f.endedFor(s, "server shutting down")
		draining(t, s.ses)
		reopen()
		require.Equal(t, `2["last"]`, p.next())
		require.Equal(t, "closed", p.next())
		require.NoError(t, receive(t, done))
	})

	// Shutdown has begun and has not reached the session.
	t.Run("CONNECT before the drain of its session", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		f.namespace("/b")
		p, s := f.connectPoller()
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		f.srv.mu.Lock()
		f.srv.closing = true
		f.srv.mu.Unlock()
		require.Equal(t, http.StatusOK, p.post("40/b,", "41/b,", "40/missing,"))
		require.Equal(t, []string{`42["last"]`}, p.poll())
		f.endedFor(s, "server shutting down")
		require.Empty(t, f.log.all())
	})

	t.Run("handshakes", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p, s := f.connectPoller()
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		done := shutdown(f, bg)
		draining(t, s.ses)
		for method, want := range map[string]int{
			http.MethodGet: http.StatusServiceUnavailable, http.MethodPost: http.StatusServiceUnavailable,
			http.MethodOptions: http.StatusOK,
		} {
			rec := httptest.NewRecorder()
			f.srv.ServeHTTP(rec, httptest.NewRequest(method, "/socket.io/?EIO=4&transport=polling", nil))
			require.Equal(t, want, rec.Code, method)
		}
		require.Equal(t, []string{`42["last"]`}, p.poll())
		require.NoError(t, receive(t, done))
		for name, srv := range map[string]*Server{"nil": nil, "zero": {}} {
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/?sid=a", nil))
			require.Equal(t, http.StatusServiceUnavailable, rec.Code, name)
		}
	})

	t.Run("Shutdown at its deadline", func(t *testing.T) {
		var forgotten, closedAfter atomic.Bool
		a := &watchedAdapter{delAll: func() { forgotten.Store(true) }}
		a.closing = func() error { closedAfter.Store(forgotten.Load()); return nil }
		f := start(t, Options{Adapter: a.factory})
		f.namespace("/")
		_, s := f.connectPoller()
		idle := f.dial(nil)
		require.NoError(t, s.SendPacket(bg, event(`["never read"]`)))
		ctx, cancel := context.WithCancel(bg)
		done := shutdown(f, ctx)
		require.Equal(t, "closed", idle.next(), "a session with an empty queue closes at once")
		cancel()
		require.ErrorIs(t, receive(t, done), context.Canceled)
		f.endedFor(s, "server shutting down")
		require.NoError(t, f.srv.Close(), "it waits for the adapter")
		require.True(t, closedAfter.Load(), "the adapter was closed after its last DelAll")
		f.idle() // the client has its ack before the CONNECT has returned
		require.NoError(t, f.srv.Shutdown(ctx), "nothing is left")
	})

	// It has given the queue up, and says so.
	t.Run("an ended ctx with a queue", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		_, s := f.connectPoller()
		require.NoError(t, s.SendPacket(bg, event(`["never read"]`)))
		ctx, cancel := context.WithCancel(bg)
		cancel()
		require.ErrorIs(t, f.srv.Shutdown(ctx), context.Canceled)
		require.False(t, s.Connected())
	})

	t.Run("an ended ctx without a queue", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		_, s := f.connectPoller()
		f.idle() // the client has its ack before the CONNECT has returned
		ctx, cancel := context.WithCancel(bg)
		cancel()
		require.NoError(t, f.srv.Shutdown(ctx))
		require.False(t, s.Connected())
	})

	// Another goroutine is closing the session, as its writer does when it sees the drain
	// first, and has not finished.
	t.Run("an ended ctx during a close", func(t *testing.T) {
		held, release := make(chan struct{}), make(chan struct{})
		f := start(t, Options{})
		f.log.watch("engineio: session close", func() { close(held); <-release })
		f.namespace("/")
		_, s := f.connectPoller()
		f.idle() // the client has its ack before the CONNECT has returned
		closed := make(chan struct{})
		go func() { defer close(closed); s.ses.end(reasonTransportClose) }()
		receive(t, held)
		ctx, cancel := context.WithCancel(bg)
		cancel()
		err := f.srv.Shutdown(ctx)
		close(release)
		receive(t, closed)
		require.NoError(t, err, "nothing was queued")
	})

	// The CONNECT is answered, and its last hook has not returned.
	t.Run("an ended ctx during a CONNECT", func(t *testing.T) {
		held, release := make(chan struct{}), make(chan struct{})
		f := start(t, Options{Hooks: &Hooks{ConnectEnd: func(context.Context, SocketInfo, error, time.Duration) { close(held); <-release }}})
		f.namespace("/")
		_, s := f.connectPoller()
		receive(t, held)
		ctx, cancel := context.WithCancel(bg)
		cancel()
		err := f.srv.Shutdown(ctx)
		close(release)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, s.Connected())
		f.idle()
		require.NoError(t, f.srv.Shutdown(ctx))
	})

	t.Run("Close", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			f.namespace("/")
			f.namespace("/b")
			p := f.dial(tr)
			s, b := f.connect(p, "/"), f.connect(p, "/b")
			require.NoError(t, f.srv.Close())
			require.False(t, s.Connected())
			require.False(t, b.Connected())
			f.endedFor(s, "server shutting down")
			f.endedFor(b, "server shutting down")
			require.Equal(t, "closed", p.next(), "no DISCONNECT")
		})
	})

	t.Run("Close with a queue", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p, s := f.connectPoller()
		require.NoError(t, s.SendPacket(bg, event(`["never read"]`)))
		require.NoError(t, f.srv.Close())
		f.endedFor(s, "server shutting down")
		require.Equal(t, "server shutting down", s.ses.conn.CloseReason())
		require.Zero(t, f.srv.engine.Count())
		status, _ := p.get()
		require.Equal(t, http.StatusBadRequest, status)
	})

	// A session that Engine.IO accepted before the shutdown and the server gets after it.
	t.Run("late session", func(t *testing.T) {
		f := start(t, Options{}, func(h http.Handler) http.Handler {
			return h.(*Server).engine // past the 503 of Server.ServeHTTP
		})
		f.srv.mu.Lock()
		f.srv.closing = true
		close(f.srv.idle)
		f.srv.mu.Unlock()
		p := f.poller()
		require.Eventually(t, func() bool { return f.srv.engine.Count() == 0 }, waitFor, time.Millisecond)
		status, _ := p.get()
		require.Equal(t, http.StatusBadRequest, status)
	})

	// The reader looked the namespace up before the session ended.
	t.Run("CONNECT on an ended session", func(t *testing.T) {
		for name, end := range map[string]func(*session){
			"drains": func(ses *session) { ses.drain(reasonShutdown) },
			"closed": func(ses *session) { ses.end(reasonShutdown) },
		} {
			t.Run(name, func(t *testing.T) {
				f := start(t, Options{})
				f.namespace("/")
				n := f.namespace("/b")
				_, s := f.connectPoller()
				require.NoError(t, s.SendPacket(bg, event(`["x"]`)))
				end(s.ses)
				b, _, err := s.ses.admit(&waitingConnect{nsp: n})
				require.NoError(t, err)
				require.Nil(t, b, "a CONNECT task on a session that has ended")
				require.Empty(t, s.ses.waiting)
			})
		}
	})

	// Close waits for a socket that another goroutine is ending, and closes the adapter
	// after it.
	closeDuring := func(t *testing.T, leave func(p *peer, s *Socket)) {
		held, release := make(chan struct{}), make(chan struct{})
		var left, closedAfter atomic.Bool
		a := &watchedAdapter{
			delAll:  func() { close(held); <-release; left.Store(true) },
			closing: func() error { closedAfter.Store(left.Load()); return nil },
		}
		f := start(t, Options{Adapter: a.factory})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		leave(p, s)
		receive(t, held)
		closed := make(chan error, 1)
		go func() { closed <- f.srv.Close() }()
		f.waitStack("(*Server).Close", "(*Socket).end(") // it waits for the socket
		select {
		case err := <-closed:
			t.Fatalf("Close returned %v before the socket had ended", err)
		default:
		}
		close(release)
		require.NoError(t, receive(t, closed))
		require.False(t, s.Connected())
		require.True(t, closedAfter.Load())
	}
	t.Run("Close during Disconnect", func(t *testing.T) {
		closeDuring(t, func(_ *peer, s *Socket) { go func() { _ = s.Disconnect() }() })
	})
	t.Run("Close during the departure of the client", func(t *testing.T) {
		closeDuring(t, func(p *peer, _ *Socket) { _ = p.conn.Close() })
	})

	// Clients connect, send and leave while the server ends.
	t.Run("under load", func(t *testing.T) {
		for _, end := range []func(*Server) error{
			(*Server).Close,
			func(srv *Server) error { return srv.Shutdown(bg) },
		} {
			f := start(t, Options{})
			require.NoError(t, f.namespace("/").OnRaw(func(context.Context, *Socket, RawEvent) error { return nil }))
			var peers []*peer
			for range 4 {
				peers = append(peers, f.dial(nil), f.dial(&polling.Transport{}))
			}
			var wg sync.WaitGroup
			for _, p := range peers {
				wg.Go(func() {
					for range 20 {
						p.send("0")
						p.send(`2["x"]`)
						p.send("1")
					}
				})
			}
			require.NotEqual(t, "closed", peers[0].next())
			require.NoError(t, end(f.srv))
			for _, c := range f.srv.namespaces {
				require.Empty(t, c.nsp.adapter.(*memoryAdapter).sids, "sockets after the end")
			}
			require.Eventually(t, func() bool { // a reader can still be closing its transport
				f.srv.mu.Lock()
				defer f.srv.mu.Unlock()
				return len(f.srv.sessions) == 0
			}, waitFor, time.Millisecond)
			require.NotContains(t, strings.Join(f.log.all(), "\n"), "WARN", "no packet is a violation")
			wg.Wait()
		}
	})
}

func TestClip(t *testing.T) {
	for _, tt := range []struct {
		in   string
		n    int
		want string
	}{{"abc", 3, "abc"}, {"abcd", 3, "abc"}, {"aéé", 4, "aé"}, {"é", 1, ""}, {"日本", 5, "日"}} {
		require.Equal(t, tt.want, clip(tt.in, tt.n))
	}
}

// TestLogHandlerCallsServer: a log handler that gets the record of a lost connection can
// call the server and its sockets, since no lock is held.
func TestLogHandlerCallsServer(t *testing.T) {
	calls := map[string]func(f *fixture, s *Socket) error{
		"Close": func(f *fixture, _ *Socket) error { return f.srv.Close() },
		// The queue is full, so the call ends the session whose record is handled.
		"SendPacket": func(_ *fixture, s *Socket) error {
			err := s.SendPacket(bg, event(`["over"]`))
			if errors.Is(err, ErrWriteBufferFull) || errors.Is(err, ErrSocketClosed) {
				return nil
			}
			return fmt.Errorf("SendPacket on a lost session: %w", err)
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			f := start(t, Options{OutboundQueueGroups: 1})
			f.namespace("/")
			p, s := f.connectPoller()
			require.NoError(t, s.SendPacket(bg, event(`["fills the queue"]`)))
			returned := make(chan error, 1)
			f.log.watch("engineio: session close", func() { returned <- call(f, s) })
			p.post("1") // Engine.IO CLOSE
			require.NoError(t, receive(t, returned))
			receive(t, s.Context().Done())
		})
	}
}
