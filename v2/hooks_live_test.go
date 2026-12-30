package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// hookRecords has the message of a record of each hook. A hook that is not in it fails
// TestHooksCoverEveryHookPoint.
var hookRecords = map[string]string{
	"HandshakeStart": "engineio: handshake start", "HandshakeEnd": "engineio: handshake end",
	"RequestRejected": "engineio: request rejected",
	"SessionOpen":     "engineio: session open", "SessionClose": "engineio: session close",
	"UpgradeStart": "engineio: upgrade start", "UpgradeEnd": "engineio: upgrade end",
	"PacketRead": "engineio: packet", "PacketWrite": "engineio: packet",
	"PingSent": "engineio: ping", "PongReceived": "engineio: pong",
	"ConnectStart": "socketio: namespace connect start", "ConnectEnd": "socketio: namespace connect",
	"Disconnect": "socketio: disconnect",
	"EventStart": "socketio: event start", "EventEnd": "socketio: event",
	"Emit": "socketio: emit", "MessageQueued": "socketio: message queued",
	"EmitStart": "socketio: emit", "EmitEnd": "socketio: ack",
	"BroadcastStart": "socketio: broadcast start", "BroadcastEnd": "socketio: broadcast",
	"WriteBufferFull":     "socketio: unhandled error",
	"AdapterPublishStart": "socketio: adapter publish start", "AdapterPublishEnd": "socketio: adapter publish end",
	"AdapterReceiveStart": "socketio: adapter receive start", "AdapterReceiveEnd": "socketio: adapter receive end",
}

// everyHook runs a server through an operation of each kind, with its failures, and ends it. o gets
// the calls of its hooks and h its records.
func everyHook(t *testing.T, o *observer, h slog.Handler) {
	t.Helper()
	opts := Options{
		Logger: slog.New(h), Adapter: brokerFactory, OutboundQueueGroups: 8,
		Engine: engineio.Options{PingInterval: 20 * time.Millisecond, PingTimeout: waitFor},
	}
	o.watch(&opts)
	f := start(t, opts)
	n := f.namespace("/")
	require.NoError(t, NewAckEvent[string, string]("ok").Handle(n, func(_ context.Context, _ *Socket, v string) (string, error) { return v, nil }))
	require.NoError(t, NewEvent[string]("fail").Handle(n, func(context.Context, *Socket, string) error { return errPrivate }))
	left := f.onDisconnect(n)
	f.use(f.namespace("/closed"), func(context.Context, *Socket, json.RawMessage) error { return errPrivate })

	// A request that is no handshake, and a session that moves to websocket.
	resp, err := http.Get(f.url + "?EIO=3&transport=polling")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	f.poller().upgrade(f)
	o.wait(t, "UpgradeEnd", 1)

	p := f.dial(nil)
	s := f.connect(p, "/")
	o.wait(t, "PongReceived", 1)
	p.send("0/closed,")
	require.Equal(t, `4/closed,{"message":"private"}`, p.next())
	p.send("0/none,")
	require.Equal(t, `4/none,{"message":"Invalid namespace"}`, p.next())
	for i, args := range []string{`["ok","v"]`, `["fail","v"]`, `["ok",7]`, `["unknown"]`} {
		p.send(fmt.Sprint("2", i, args))
		require.True(t, strings.HasPrefix(p.next(), fmt.Sprint("3", i)))
	}

	answered := make(chan error, 1)
	go func() {
		_, err := NewAckEvent[string, string]("ask").EmitWithAck(bg, s, "v")
		answered <- err
	}()
	p.send("3" + strings.TrimSuffix(strings.TrimPrefix(p.next(), "2"), `["ask","v"]`) + `[null,"v"]`)
	require.NoError(t, receive(t, answered))
	require.NoError(t, news.Emit(bg, s, "v"))
	require.Equal(t, `2["news","v"]`, p.next())
	for _, name := range []string{"cast", "refused", "garbled"} {
		result, err := NewEvent[string](name).EmitTo(bg, n.To(), "v")
		require.Equal(t, name == "refused", errors.Is(err, errBroker))
		require.Equal(t, name == "cast", result.LocalRecipients == 1)
	}
	require.Equal(t, `2["cast","v"]`, p.next())
	p.send("1")
	require.Equal(t, "/ "+reasonClientDisconnect, receive(t, left))

	// A client that polls no more.
	_, full := f.connectPoller()
	for err = nil; err == nil; {
		err = news.Emit(bg, full, "v")
	}
	require.ErrorIs(t, err, ErrWriteBufferFull)
	require.Equal(t, "/ "+reasonWriteBufferFull, receive(t, left))
	require.NoError(t, f.srv.Shutdown(bg))
	quiesce(t)
}

// TestHooksCoverEveryHookPoint: the server calls every hook of both layers and writes a record for
// it. Each start has one end.
func TestHooksCoverEveryHookPoint(t *testing.T) {
	ownLogging(t, slog.DiscardHandler)
	t.Run("every hook", func(t *testing.T) {
		o, log := &observer{}, newSink(logger.LevelTrace)
		everyHook(t, o, log)
		fields := 0
		for _, layer := range []reflect.Type{reflect.TypeFor[engineio.Hooks](), reflect.TypeFor[Hooks]()} {
			for field := range layer.Fields() {
				fields++
				require.NotEmpty(t, o.find(field.Name), "calls of %s", field.Name)
				require.NotEmpty(t, hookRecords[field.Name], "no record for %s", field.Name)
				require.NotEmpty(t, log.find(hookRecords[field.Name]), "%s of %s", hookRecords[field.Name], field.Name)
			}
		}
		require.Len(t, hookRecords, fields)
		require.NotEmpty(t, log.find("engineio: packet", "dir", "in"))
		require.NotEmpty(t, log.find("engineio: packet", "dir", "out"))
		require.Len(t, log.find("socketio: unhandled error", "err", ErrWriteBufferFull.Error()), 1, "by the hook only")
		o.balanced(t)

		socket := o.find("Disconnect")[0]
		require.Equal(t, []string{
			"ConnectStart", "ConnectEnd", "EventStart ok", "EventEnd ok ok", "EventStart fail", "EventEnd fail error",
			"EventStart ok", "EventEnd ok decode_error", "EventStart unknown", "EventEnd unknown no_handler",
			"Disconnect " + reasonClientDisconnect,
		}, o.story(SocketID(of[SocketInfo](socket).SocketID)))
		require.NoError(t, socket.ctx.Err())
		measured(t, of[time.Duration](socket))
		for i, c := range o.find("EventEnd") {
			e, r := of[EventInfo](c), of[EventResult](c)
			require.Equal(t, i < 3, e.HandlerFound)
			require.True(t, e.NeedAck)
			require.Equal(t, uint64(i), e.AckID)
			require.True(t, r.AckQueued)
			measured(t, r.Duration)
			require.Equal(t, i == 0, r.Err == nil)
		}
		var refused []SocketInfo
		for _, c := range o.find("ConnectEnd") {
			switch err := of[error](c); {
			case errors.Is(err, ErrUnknownNamespace):
				refused = append(refused, of[SocketInfo](c))
			case err != nil:
				require.ErrorIs(t, err, errPrivate)
			}
		}
		require.Len(t, refused, 1)
		require.Equal(t, SocketInfo{SID: refused[0].SID, Namespace: "/none"}, refused[0])
		full := of[SocketInfo](o.find("WriteBufferFull")[0])
		require.NotEmpty(t, full.SocketID)
		require.Equal(t, "/", full.Namespace)
		require.NoError(t, o.find("WriteBufferFull")[0].ctx.Err())
	})

	// The application code of each hook and record calls the socket it is told of.
	t.Run("no lock", func(t *testing.T) {
		type nested struct{}
		var sockets sync.Map // by session and namespace, and by ID
		calls := atomic.Int32{}
		use := func(ctx context.Context, key string) {
			if ctx.Value(nested{}) != nil {
				return
			}
			v, ok := sockets.Load(key)
			if !ok {
				return
			}
			calls.Add(1)
			s := v.(*Socket)
			_ = s.Rooms()
			_ = s.Join("hook")
			_ = NewEvent[string]("nested").Emit(context.WithValue(ctx, nested{}, true), s, "v")
		}
		for _, by := range []string{"hook", "log handler"} {
			t.Run(by, func(t *testing.T) {
				calls.Store(0)
				o := &observer{}
				h := slog.DiscardHandler
				if by == "hook" {
					o.onCall = func(c hookCall) {
						for _, id := range []string{of[SocketInfo](c).SocketID, of[EventInfo](c).Socket.SocketID, of[EmitInfo](c).Socket.SocketID} {
							use(c.ctx, id)
						}
					}
				} else {
					h = callingHandler{func(ctx context.Context, attrs map[string]string) { use(ctx, attrs["sid"]+attrs["nsp"]) }}
				}
				opts := Options{Logger: slog.New(h)}
				o.watch(&opts)
				f := start(t, opts)
				n := f.namespace("/")
				f.use(n, func(_ context.Context, s *Socket, _ json.RawMessage) error {
					sockets.Store(string(s.ID()), s)
					sockets.Store(s.ses.conn.ID()+"/", s)
					return nil
				})
				f.raw(n, func(_ context.Context, s *Socket, e RawEvent) error { return errPrivate })
				ended := f.onDisconnect(n)
				overTransports(t, func(t *testing.T, tr transport.Transport) {
					p := f.dial(tr)
					p.send("0")
					p.send(`2["e"]`) // dropped, or an event behind the ack
					var s *Socket
					require.Eventually(t, func() bool {
						v, ok := sockets.Load(p.conn.ID() + "/")
						if ok {
							s = v.(*Socket)
						}
						return ok
					}, waitFor, time.Millisecond)
					receive(t, connected(s))
					p.send(`27["e"]`)
					require.NoError(t, news.Emit(bg, s, "v"))
					_, err := news.EmitTo(bg, n.To(), "v")
					require.NoError(t, err)
					for got := ""; !strings.HasPrefix(got, "37"); {
						got = p.next()
					}
					p.send("1")
					require.Equal(t, "/ "+reasonClientDisconnect, receive(t, ended))
				})
				require.NoError(t, f.srv.Shutdown(bg))
				require.Greater(t, calls.Load(), int32(10))
				o.balanced(t)
			})
		}
	})

	// The events and the end that arrive while ConnectEnd runs wait for it, and the session goes on.
	t.Run("ConnectEnd first", func(t *testing.T) {
		gate := newHold(t)
		o := &observer{}
		o.onCall = func(c hookCall) {
			if c.hook == "ConnectEnd" && of[SocketInfo](c).Namespace == "/" {
				_ = gate.run(c.ctx, nil)
			}
		}
		opts := Options{}
		o.watch(&opts)
		f := start(t, opts)
		n := f.namespace("/")
		f.raw(n, func(context.Context, *Socket, RawEvent) error { return nil })
		ended := f.onDisconnect(n)

		p := f.dial(nil)
		s := f.connect(p, "/")
		receive(t, gate.entered)
		p.send(`2["first"]`)
		f.waitingEvents(s, 1)
		gate.let(nil)
		o.wait(t, "EventEnd", 1)

		p = f.dial(nil)
		s2 := f.connect(p, "/")
		receive(t, gate.entered)
		p.send(`2["second",{"a":1}]`)
		p.send(`29["third"]`)
		p.send("1")
		f.endedFor(s2, reasonClientDisconnect)
		p.alive()
		ended.none(t)
		require.Equal(t, []string{"ConnectStart", "ConnectEnd", "EventStart first", "EventEnd first ok"}, o.story(s.ID()))
		require.Equal(t, []string{"ConnectStart"}, o.story(s2.ID())) // the call of ConnectEnd is kept when it returns
		gate.let(nil)
		require.Equal(t, "/ "+reasonClientDisconnect, receive(t, ended))
		require.Equal(t, []string{
			"ConnectStart", "ConnectEnd", "EventStart second", "EventEnd second closed", "EventStart third", "EventEnd third closed",
			"Disconnect " + reasonClientDisconnect,
		}, o.story(s2.ID()))
		require.NoError(t, f.srv.Shutdown(bg))
		o.balanced(t)
	})

	// The events that wait behind a handler when the socket ends.
	t.Run("discarded events", func(t *testing.T) {
		o := &observer{}
		opts := Options{}
		o.watch(&opts)
		f := start(t, opts)
		n := f.namespace("/")
		h := f.blocker(n)
		errs := f.onError(n)
		ended := f.onDisconnect(n)
		require.NoError(t, news.Handle(n, func(context.Context, *Socket, string) error { return nil }))
		p := f.dial(nil)
		s := f.connect(p, "/")
		long := strings.Repeat("n", 300)
		p.send(`2["runs"]`)
		p.send(`28["news","v"]`)
		p.send(`2["` + long + `"]`)
		f.waitingEvents(s, 2)
		receive(t, h.entered)
		require.NoError(t, s.Disconnect())
		s.mu.Lock()
		for _, e := range s.queue {
			require.Nil(t, e.packet.Data, "the payload is freed")
		}
		s.mu.Unlock()
		h.let(nil)
		require.Equal(t, "/ "+reasonServerDisconnect, receive(t, ended))
		require.Equal(t, []string{
			"ConnectStart", "ConnectEnd", "EventStart runs", "EventEnd runs ok",
			"EventStart news", "EventEnd news closed", "EventStart " + long[:256], "EventEnd " + long[:256] + " closed",
			"Disconnect " + reasonServerDisconnect,
		}, o.story(s.ID()))
		event := o.find("EventEnd")[1]
		require.True(t, of[EventInfo](event).HandlerFound)
		require.Equal(t, uint64(8), of[EventInfo](event).AckID)
		require.False(t, of[EventResult](event).AckQueued)
		require.ErrorIs(t, of[EventResult](event).Err, ErrSocketClosed)
		require.NoError(t, f.srv.Shutdown(bg))
		errs.none(t)
		require.Empty(t, f.log.all())
		o.balanced(t)
	})

	// The ends of a CONNECT without an ack while a callback runs. OnDisconnect runs for some, when
	// that is OnConnect, and the Disconnect hook for none.
	t.Run("without an ack", func(t *testing.T) {
		type end struct {
			end  func(f *fixture, p *peer, s *Socket, h *hold)
			err  error
			text string
			left bool // OnDisconnect runs after OnConnect
		}
		ends := map[string]end{
			"rejected":    {func(_ *fixture, _ *peer, _ *Socket, h *hold) { h.let(errPrivate) }, errPrivate, "private", false},
			"client left": {func(f *fixture, p *peer, s *Socket, h *hold) { p.send("1"); f.endedFor(s, leftFirst); h.let(nil) }, ErrSocketClosed, "socketio: socket closed: " + leftFirst, true},
			"deadline":    {func(f *fixture, _ *peer, s *Socket, h *hold) { f.endedFor(s, reasonConnectTimeout); h.let(nil) }, context.DeadlineExceeded, "context deadline exceeded", true},
			"session lost": {func(f *fixture, p *peer, s *Socket, h *hold) {
				_ = p.conn.Close()
				receive(f.t, s.Context().Done())
				h.let(nil)
			}, ErrSocketClosed, "socketio: socket closed: transport close", true},
			// After OnConnect the client gets the ack.
			"Disconnect": {func(f *fixture, _ *peer, s *Socket, h *hold) { require.NoError(f.t, s.Disconnect()); h.let(nil) }, ErrSocketClosed, "socketio: socket closed: " + reasonServerDisconnect, false},
		}
		// run reports false when the deadline has passed before the callback started.
		run := func(t *testing.T, in string, c end, timeout time.Duration) bool {
			o := &observer{}
			opts := Options{ConnectTimeout: timeout}
			o.watch(&opts)
			f := start(t, opts)
			n := f.namespace("/")
			h := newHold(t)
			if in == "middleware" {
				f.use(n, h.middleware)
			} else {
				f.onConnect(n, h.run)
			}
			left := f.onDisconnect(n)
			p := f.dial(nil)
			p.send("0")
			s, _ := h.nextOr(p)
			if s == nil {
				return false
			}
			c.end(f, p, s, h)
			if c.left && in == "OnConnect" {
				require.Equal(t, "/ "+s.endedFor(), receive(t, left))
			}
			got := o.wait(t, "ConnectEnd", 1)[0]
			require.ErrorIs(t, of[error](got), c.err)
			require.NoError(t, f.srv.Shutdown(bg))
			require.Equal(t, []string{"ConnectStart", "ConnectEnd " + c.text}, o.story(s.ID()))
			left.none(t)
			o.balanced(t)
			return true
		}
		for _, in := range []string{"middleware", "OnConnect"} {
			for name, c := range ends {
				if name == "Disconnect" && in == "OnConnect" {
					continue
				}
				t.Run(in+"/"+name, func(t *testing.T) {
					if name == "deadline" {
						atDeadline(t, 50*time.Millisecond, func(t *testing.T, timeout time.Duration) bool { return run(t, in, c, timeout) })
						return
					}
					require.True(t, run(t, in, c, time.Hour))
				})
			}
		}
	})

	// A CONNECT that a bound refuses, one that waits, and one that the drain meets.
	t.Run("refused and waiting", func(t *testing.T) {
		o := &observer{}
		opts := Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour}
		o.watch(&opts)
		f := start(t, opts)
		h := newHold(t)
		p := f.dial(nil)
		for i := range maxWaiting + 2 {
			f.onConnect(f.namespace(fmt.Sprint("/", i)), h.run)
			p.send(fmt.Sprint("0/", i, ","))
		}
		require.Equal(t, fmt.Sprint("4/", maxWaiting+1, ",", refusedError), p.next())
		refused := o.wait(t, "ConnectEnd", 1)
		require.ErrorIs(t, of[error](refused[0]), errTooManyConnects)
		h.open()
		_ = p.conn.Close()
		require.NoError(t, f.srv.Shutdown(bg))
		require.Less(t, len(o.find("ConnectStart")), maxWaiting+2, "the CONNECTs that waited have no hook")
		o.balanced(t)
	})

	// The hooks of refused CONNECTs do not hold the reader, and a client cannot start any number of them.
	t.Run("refused CONNECTs", func(t *testing.T) {
		gate := newHold(t)
		o := &observer{onCall: func(c hookCall) {
			if c.hook == "ConnectStart" {
				_ = gate.run(c.ctx, nil)
			}
		}}
		opts := Options{}
		o.watch(&opts)
		f := start(t, opts)
		p := f.dial(nil)
		ses := f.opened(p)
		for range maxWaiting {
			p.alive()
		}
		p.send("0/last,")
		receive(t, ses.done)
		require.Equal(t, reasonHandlerQueueFull, ses.endReason())
		gate.open()
		require.NoError(t, f.srv.Shutdown(bg))
		require.Len(t, o.find("ConnectEnd"), maxWaiting+1)
		require.Contains(t, f.log.all(), "WARN socketio: unhandled error nsp=/last err="+errRefusedConnects.Error())
		o.balanced(t)
	})

	// A hook that ends its goroutine loses no other step.
	t.Run("Goexit", func(t *testing.T) {
		t.Run("refused CONNECT", func(t *testing.T) {
			ended := make(chan error, 1)
			f := start(t, Options{Hooks: &Hooks{
				ConnectStart: func(context.Context, SocketInfo) context.Context { runtime.Goexit(); return nil },
				ConnectEnd:   func(_ context.Context, _ SocketInfo, err error, _ time.Duration) { ended <- err },
			}})
			f.dial(nil).alive()
			require.Equal(t, ErrUnknownNamespace, receive(t, ended))
			f.idle()
		})
		for _, hook := range []string{"ConnectStart", "ConnectEnd", "EventStart", "EventEnd", "Disconnect"} {
			t.Run(hook, func(t *testing.T) {
				o := &observer{}
				o.onCall = func(c hookCall) {
					if c.hook == hook {
						o.mu.Lock()
						o.calls = append(o.calls, c)
						o.mu.Unlock()
						runtime.Goexit()
					}
				}
				opts := Options{}
				o.watch(&opts)
				f := start(t, opts)
				n := f.namespace("/")
				require.NoError(t, news.Handle(n, func(context.Context, *Socket, string) error { return nil }))
				ended := f.onDisconnect(n)
				p := f.dial(nil)
				s := f.connect(p, "/")
				p.send(`21["news","v"]`)
				want, result := "31[null]", "ok"
				if hook == "EventStart" { // the event has started
					want, result = "31"+internalReply, "error"
				}
				require.Equal(t, want, p.next())
				p.send("1")
				require.Equal(t, "/ "+reasonClientDisconnect, receive(t, ended))
				f.idle()
				require.Equal(t, []string{"ConnectStart", "ConnectEnd", "EventStart news", "EventEnd news " + result, "Disconnect " + reasonClientDisconnect}, o.story(s.ID()))
			})
		}
	})

	// Without hooks and OnDisconnect the worker of an ended socket only writes its record: it counts
	// neither as a handler that runs on nor for Shutdown.
	t.Run("record only", func(t *testing.T) {
		release := make(chan struct{})
		h := callingHandler{func(_ context.Context, attrs map[string]string) {
			if attrs["msg"] == "socketio: disconnect" {
				<-release
			}
		}}
		f := start(t, Options{Logger: slog.New(h)})
		defer close(release)
		f.namespace("/")
		p := f.dial(nil)
		for range maxOutlived + 5 {
			f.connect(p, "/")
			p.send("1")
		}
		p.alive()
		f.connect(p, "/")
		done, cancel := context.WithCancel(bg)
		cancel()
		f.queued(f.session(p.conn.ID()), 0)
		receive(t, f.srv.userCode.returned()) // the task of the last CONNECT has returned
		require.NoError(t, f.srv.Shutdown(done))
	})
}

// measured requires that a hook has got a duration. The clock of Windows advances in steps, within
// which a short one is zero.
func measured(t *testing.T, d time.Duration) {
	t.Helper()
	require.GreaterOrEqual(t, d, time.Duration(0))
	if runtime.GOOS != "windows" {
		require.NotZero(t, d)
	}
}

// connected returns a channel that is closed once the CONNECT ack of s was queued.
func connected(s *Socket) <-chan struct{} {
	c := make(chan struct{})
	go func() {
		defer close(c)
		for s.Connected() {
			s.mu.Lock()
			acked := s.acked
			s.mu.Unlock()
			if acked {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	return c
}

// callingHandler calls f with each record of the server, its message as "msg".
type callingHandler struct {
	f func(context.Context, map[string]string)
}

func (callingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h callingHandler) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h callingHandler) WithGroup(string) slog.Handler          { return h }
func (h callingHandler) Handle(ctx context.Context, r slog.Record) error {
	attrs := map[string]string{"msg": r.Message}
	r.Attrs(func(a slog.Attr) bool { attrs[a.Key] = a.Value.String(); return true })
	h.f(ctx, attrs)
	return nil
}

// TestMessageQueuedCountsOnce: MessageQueued is called once for each socket whose queue took an
// event, whoever sent it, with the context of the sender, and for nothing else.
func TestMessageQueuedCountsOnce(t *testing.T) {
	for name, factory := range map[string]AdapterFactory{"memory": nil, "broker": brokerFactory} {
		t.Run(name, func(t *testing.T) {
			o := &observer{}
			opts := Options{Adapter: factory}
			o.watch(&opts)
			f := start(t, opts)
			n := f.namespace("/")
			f.onConnect(n, func(ctx context.Context, s *Socket) error { return news.Emit(ctx, s, "held") })
			require.NoError(t, NewAckEvent[string, string]("ok").Handle(n, func(_ context.Context, _ *Socket, v string) (string, error) { return v, nil }))
			var sockets []*Socket
			var peers []*peer
			for range 3 {
				p := f.dial(nil)
				sockets, peers = append(sockets, f.connect(p, "/")), append(peers, p)
				require.Equal(t, `2["news","held"]`, p.next())
			}
			count := func() map[string]int {
				got := map[string]int{}
				for _, c := range o.find("MessageQueued") {
					got[of[EmitInfo](c).Event]++
				}
				return got
			}
			require.Equal(t, map[string]int{"news": 3}, count())

			ctx := context.WithValue(bg, startKey("caller"), 1)
			s, p := sockets[0], peers[0]
			require.NoError(t, NewEvent[string]("emit").Emit(ctx, s, "v"))
			require.NoError(t, s.SendPacket(ctx, event(` [ "sent\u0021" ,1,2]`)))
			result, err := NewEvent[string]("cast").EmitTo(ctx, n.To(), "v")
			require.NoError(t, err)
			require.Equal(t, 3, result.LocalRecipients)
			_, err = n.To().Except(s.ID()).SendPacket(ctx, event(`["raw",1,2]`))
			require.NoError(t, err)
			require.NoError(t, n.LocalSockets().Deliver(ctx, s.ID(), event(`["delivered"]`)))
			asking, cancel := context.WithCancel(ctx)
			defer cancel()
			asked := make(chan error, 1)
			go func() { _, err := s.RequestAck(asking, event(`["asked"]`)); asked <- err }()
			require.Eventually(t, func() bool { return count()["asked"] == 1 }, waitFor, time.Millisecond)
			cancel()
			require.ErrorIs(t, receive(t, asked), context.Canceled)
			p.send(`21["ok","v"]`) // its answer is no event
			o.wait(t, "EventEnd", 1)
			// None of these is queued.
			require.Error(t, s.SendPacket(ctx, parser.Packet{Type: parser.Ack}))
			require.ErrorIs(t, s.SendPacket(ctx, event(`["long","`+strings.Repeat("x", 2<<20)+`"]`)), ErrMessageTooLarge)
			_, err = n.To().SendPacket(ctx, parser.Packet{Type: parser.Ack})
			require.Error(t, err)
			require.NoError(t, s.Disconnect())
			require.ErrorIs(t, news.Emit(ctx, s, "v"), ErrSocketClosed)

			require.Equal(t, map[string]int{"news": 3, "emit": 1, "sent!": 1, "cast": 3, "raw": 2, "delivered": 1, "asked": 1}, count())
			for _, c := range o.find("MessageQueued") {
				if e := of[EmitInfo](c); e.Event != "news" && name == "memory" { // that broker loses the context
					require.Equal(t, 1, c.ctx.Value(startKey("caller")), e.Event)
				}
			}
			emits := map[string]int{}
			for _, c := range o.find("Emit") {
				emits[of[EmitInfo](c).Event]++
			}
			require.Equal(t, map[string]int{"news": 4, "emit": 1, "sent!": 1, "": 1, "long": 1}, emits)
			require.Len(t, o.find("BroadcastStart"), 2)
			require.NoError(t, f.srv.Shutdown(bg))
			o.balanced(t)
		})
	}
}

// TestHookOrder: when the hooks of an event, of an emit and of a socket come, and with which times.
func TestHookOrder(t *testing.T) {
	const pause = 20 * time.Millisecond
	o := &observer{}
	opts := Options{}
	o.watch(&opts)
	f := start(t, opts)
	n := f.namespace("/")
	connecting := newHold(t)
	f.onConnect(n, connecting.run)
	require.NoError(t, news.Handle(n, func(context.Context, *Socket, string) error { return nil }))
	h := newHold(t)
	f.raw(n, func(ctx context.Context, s *Socket, _ RawEvent) error {
		_ = h.run(ctx, s)
		return errPrivate
	})
	ends := make(chan int, 1)
	require.NoError(t, n.OnError(func(context.Context, *Socket, error) { ends <- len(o.find("EventEnd")) }))

	p := f.dial(nil)
	p.send("0")
	connecting.next()
	called := time.Now()
	time.Sleep(pause) // it makes the two times below differ, whatever the machine does
	released := time.Now()
	connecting.let(nil)
	p.next()
	s := f.socket(f.session(p.conn.ID()), "/")
	require.GreaterOrEqual(t, of[time.Duration](o.wait(t, "ConnectEnd", 1)[0]), released.Sub(called))

	// OnError follows EventEnd. A client chose the name of an event that OnRaw gets.
	p.send(`2["chosen by the client"]`)
	h.next()
	h.let(nil)
	require.Equal(t, 1, receive(t, ends))
	e := o.find("EventEnd")[0]
	require.False(t, of[EventInfo](e).HandlerFound)
	require.Equal(t, EventResultError, of[EventResult](e).Result)

	// Emit is an attempt and precedes the queue.
	require.NoError(t, news.Emit(bg, s, "v"))
	calls := o.all()
	require.Equal(t, "Emit", calls[len(calls)-2].hook)
	require.Equal(t, "MessageQueued", calls[len(calls)-1].hook)

	// A discarded event has the time since its arrival, the end of the socket that since the ack.
	p.send(`2["runs"]`)
	h.next()
	p.send(`2["news","v"]`)
	f.waitingEvents(s, 1)
	arrived := time.Now()
	time.Sleep(pause)
	left := time.Now()
	require.NoError(t, s.Disconnect())
	h.let(nil)
	discarded := of[EventResult](o.wait(t, "EventEnd", 3)[2])
	require.Equal(t, EventResultClosed, discarded.Result)
	require.GreaterOrEqual(t, discarded.Duration, left.Sub(arrived))
	lived := of[time.Duration](o.wait(t, "Disconnect", 1)[0])
	require.GreaterOrEqual(t, lived, left.Sub(arrived))
	require.LessOrEqual(t, lived, time.Since(released))
	s.mu.Lock()
	defer s.mu.Unlock()
	require.False(t, s.since.Before(released), "the time counts from the ack")
}

// TestAckNotQueued: a handler can return nil when its acknowledgement can no longer be queued.
func TestAckNotQueued(t *testing.T) {
	o, log := &observer{}, newSink(logger.LevelTrace)
	opts := Options{Logger: slog.New(log)}
	o.watch(&opts)
	f := start(t, opts)
	n := f.namespace("/")
	require.NoError(t, NewAckEvent[string, string]("leave").Handle(n, func(_ context.Context, s *Socket, v string) (string, error) {
		return v, s.Disconnect()
	}))
	p := f.dial(nil)
	f.connect(p, "/")
	p.send(`27["leave","v"]`)
	require.Equal(t, "1", p.next())
	o.wait(t, "Disconnect", 1)
	end := o.find("EventEnd")
	require.Len(t, end, 1)
	require.True(t, of[EventInfo](end[0]).NeedAck)
	require.Equal(t, EventResultOK, of[EventResult](end[0]).Result)
	require.False(t, of[EventResult](end[0]).AckQueued)
	log.wait(t, "socketio: event", "ack_id", "7", "result", "ok")
	require.Empty(t, log.find("socketio: ack"))
	p.alive()
}

// TestBoundaryRecords: a logger at DEBUG gets the start and the end of a socket, and the records that
// the server writes without a hook have the context of the session.
func TestBoundaryRecords(t *testing.T) {
	type key struct{}
	log := newSink(slog.LevelDebug)
	var mu sync.Mutex
	seen := map[string]any{} // the value of the session in the context, by message and error
	h := callingHandler{func(ctx context.Context, attrs map[string]string) {
		mu.Lock()
		defer mu.Unlock()
		seen[attrs["msg"]+attrs["err"]] = ctx.Value(key{})
	}}
	opts := Options{Logger: slog.New(fanout{log, h})}
	opts.Engine.Hooks = &engineio.Hooks{SessionOpen: func(ctx context.Context, _ engineio.SessionInfo) context.Context {
		return context.WithValue(ctx, key{}, "session")
	}}
	f := start(t, opts)
	f.namespace("/")
	f.use(f.namespace("/b"), func(context.Context, *Socket, json.RawMessage) error {
		return &ConnectError{Message: "no", Data: json.RawMessage("{")}
	})
	p := f.dial(nil)
	f.connect(p, "/")
	p.send(`399[]`) // answers nothing
	p.send("0/b,")
	require.Equal(t, `4/b,{"message":"no"}`, p.next())
	p.send("1")
	log.wait(t, "socketio: disconnect", "reason", leftFirst)
	require.Len(t, log.find("socketio: namespace connect", "nsp", "/", "err", ""), 1)
	p.send(`4{"message":"a"}`) // only a server sends it
	require.Equal(t, "closed", p.next())
	log.wait(t, "socketio: unhandled error", "err", errConnectError.Error())
	require.NoError(t, f.srv.Shutdown(bg))
	// A connection that does not close is a failure that no caller needs.
	newSession(f.srv, unclosable{ctx: context.WithValue(bg, key{}, "session")}).end(reasonShutdown)
	require.Len(t, log.find("socketio: session close failed", "sid", "unclosable", "err", "private"), 1)
	mu.Lock()
	defer mu.Unlock()
	omitted := false
	for record, value := range seen {
		if strings.HasPrefix(record, "socketio: ") {
			require.Equal(t, "session", value, record)
		}
		omitted = omitted || strings.HasPrefix(record, "socketio: unhandled errorsocketio: the data of a ConnectError")
	}
	require.True(t, omitted)
	require.Contains(t, seen, "socketio: packet dropped")
	require.Contains(t, seen, "socketio: unhandled error"+errConnectError.Error())

	quiet := newSink(slog.LevelInfo)
	srv, err := NewServer(Options{Logger: slog.New(quiet)})
	require.NoError(t, err)
	newSession(srv, unclosable{ctx: bg}).end(reasonShutdown)
	require.NoError(t, srv.Close())
	require.Empty(t, quiet.records(), "at DEBUG")
}

// unclosable is an engineConn that has not ended and whose close fails.
type unclosable struct {
	engineConn
	ctx context.Context
}

func (c unclosable) LifetimeContext() context.Context { return c.ctx }
func (unclosable) ID() string                         { return "unclosable" }
func (unclosable) CloseReason() string                { return "" }
func (unclosable) CloseWithReason(string) error       { return errPrivate }

// fanout gives a record to both handlers.
type fanout struct{ a, b slog.Handler }

func (h fanout) Enabled(ctx context.Context, l slog.Level) bool { return h.a.Enabled(ctx, l) }
func (h fanout) Handle(ctx context.Context, r slog.Record) error {
	return errors.Join(h.a.Handle(ctx, r), h.b.Handle(ctx, r))
}
func (h fanout) WithAttrs(attrs []slog.Attr) slog.Handler {
	return fanout{h.a.WithAttrs(attrs), h.b.WithAttrs(attrs)}
}
func (h fanout) WithGroup(name string) slog.Handler {
	return fanout{h.a.WithGroup(name), h.b.WithGroup(name)}
}

// TestAdapterSpanLifecycle: the hooks of an adapter have one end each, also on a failure, and
// their contexts are those of the broadcast.
func TestAdapterSpanLifecycle(t *testing.T) {
	o := &observer{}
	opts := Options{Adapter: brokerFactory}
	o.watch(&opts)
	f := start(t, opts)
	n := f.namespace("/")
	f.connect(f.dial(nil), "/")
	for _, name := range []string{"cast", "refused", "garbled"} {
		_, _ = NewEvent[string](name).EmitTo(bg, n.To().Local(), "v")
	}
	o.pairs(t, "AdapterPublishStart", 3)
	o.pairs(t, "AdapterReceiveStart", 2)
	for i, want := range []error{nil, errBroker, nil} {
		require.Equal(t, want, of[error](o.find("AdapterPublishEnd")[i]))
		require.NotNil(t, o.find("AdapterPublishStart")[i].ctx.Value(startKey("BroadcastStart")))
		require.Equal(t, want, of[error](o.find("BroadcastEnd")[i]))
	}
	for i, want := range []error{nil, errBroker} {
		require.Equal(t, want, of[error](o.find("AdapterReceiveEnd")[i]))
	}
	queued := o.find("MessageQueued")
	require.Len(t, queued, 1)
	require.NotNil(t, queued[0].ctx.Value(startKey("AdapterReceiveStart")))
	rooms := n.To("a", "b").Except("c")
	_, err := news.EmitTo(bg, rooms, "v")
	require.NoError(t, err)
	require.Equal(t, BroadcastInfo{Namespace: "/", Event: "news", Rooms: []Room{"a", "b"}, Except: []Room{"c"}}, of[BroadcastInfo](o.find("BroadcastStart")[3]))
	info, result := of[BroadcastInfo](o.find("BroadcastEnd")[0]), of[BroadcastResult](o.find("BroadcastEnd")[0])
	require.Equal(t, BroadcastInfo{Namespace: "/", Event: "cast", Local: true}, BroadcastInfo{Namespace: info.Namespace, Event: info.Event, Local: info.Local})
	require.Equal(t, BroadcastResult{LocalRecipients: 1, Published: true}, result)

	// An adapter that ends the goroutine of its caller.
	n.adapter = exitingAdapter{n.adapter}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = news.EmitTo(bg, n.To(), "v")
	}()
	receive(t, done)
	require.Error(t, of[error](o.find("BroadcastEnd")[4]))
	require.NoError(t, f.srv.Shutdown(bg))
	o.balanced(t)
}

// pairs requires n calls of the hook start and of its end.
func (o *observer) pairs(t testing.TB, start string, n int) {
	t.Helper()
	require.Len(t, o.find(start), n)
	require.Len(t, o.find(hookEnds[start]), n)
}

type exitingAdapter struct{ Adapter }

func (exitingAdapter) Broadcast(context.Context, parser.Packet, BroadcastOptions) (BroadcastResult, error) {
	runtime.Goexit()
	return BroadcastResult{}, nil
}

// watchedSocket starts a server with o and connects a socket.
func watchedSocket(t *testing.T, o *observer, opts Options) (*fixture, *peer, *Socket) {
	t.Helper()
	o.watch(&opts)
	f := start(t, opts)
	f.namespace("/")
	p := f.dial(nil)
	return f, p, f.connect(p, "/")
}

// TestEmitWithAckEndsOnDisconnect: every request has one EmitEnd, also when its socket ends or it is
// not queued, with the error of the caller.
func TestEmitWithAckEndsOnDisconnect(t *testing.T) {
	ask := NewAckEvent[string, int]("ask")
	for name, c := range map[string]struct {
		end    func(p *peer, s *Socket, id string)
		err    error
		queued bool
	}{
		"Disconnect":   {func(_ *peer, s *Socket, _ string) { _ = s.Disconnect() }, ErrSocketClosed, true},
		"lost session": {func(p *peer, _ *Socket, _ string) { _ = p.conn.Close() }, ErrSocketClosed, true},
		"answer":       {func(p *peer, _ *Socket, id string) { p.send("3" + id + "[null,1]") }, nil, true},
		"failure":      {func(p *peer, _ *Socket, id string) { p.send("3" + id + `[{"code":"c","message":"m"}]`) }, &AckError{Code: "c", Message: "m"}, true},
	} {
		t.Run(name, func(t *testing.T) {
			o := &observer{}
			f, p, s := watchedSocket(t, o, Options{})
			result := make(chan error, 1)
			go func() { _, err := ask.EmitWithAck(bg, s, "v"); result <- err }()
			id := strings.TrimSuffix(strings.TrimPrefix(p.next(), "2"), `["ask","v"]`)
			require.Empty(t, o.find("EmitEnd"))
			c.end(p, s, id)
			err := receive(t, result)
			end := o.find("EmitEnd")
			require.Len(t, end, 1)
			require.Equal(t, c.err, of[error](end[0]))
			require.Equal(t, err, of[error](end[0]))
			require.Equal(t, id, fmt.Sprint(of[EmitInfo](end[0]).AckID))
			require.Equal(t, "ask", of[EmitInfo](end[0]).Event)
			measured(t, of[time.Duration](end[0]))
			queued := o.find("MessageQueued")
			require.Len(t, queued, 1)
			require.NotNil(t, queued[0].ctx.Value(startKey("EmitStart")))
			require.Empty(t, o.find("Emit"))
			require.NoError(t, f.srv.Shutdown(bg))
			o.balanced(t)
		})
	}

	t.Run("not queued", func(t *testing.T) {
		o := &observer{}
		f, _, s := watchedSocket(t, o, Options{MaxPendingAcks: 1})
		ctx, cancel := context.WithCancel(bg)
		result := make(chan error, 1)
		go func() { _, err := ask.EmitWithAck(ctx, s, "v"); result <- err }()
		o.wait(t, "MessageQueued", 1)
		_, err := ask.EmitWithAck(bg, s, "v")
		require.Equal(t, ErrTooManyPendingAcks, err)
		cancel()
		require.ErrorIs(t, receive(t, result), context.Canceled)
		_, err = ask.EmitWithAck(ctx, s, "v")
		require.ErrorIs(t, err, context.Canceled)
		s.nsp.acks.Store(math.MaxInt64)
		_, err = ask.EmitWithAck(bg, s, "v")
		require.ErrorIs(t, err, ErrAckIDExhausted)
		require.NoError(t, s.Disconnect())
		_, err = s.RequestAck(bg, event(`["ask"]`))
		require.Equal(t, ErrSocketClosed, err)
		require.Len(t, o.find("EmitEnd"), 5)
		require.Len(t, o.find("MessageQueued"), 1)
		var none *Socket
		_, err = ask.EmitWithAck(bg, none, "v")
		require.Equal(t, ErrSocketClosed, err)
		require.Equal(t, ErrSocketClosed, news.Emit(bg, none, "v"))
		require.NoError(t, f.srv.Shutdown(bg))
		o.balanced(t)
	})

	// The caller waits until its own context ends, not that of the hook.
	t.Run("context of EmitStart", func(t *testing.T) {
		f := start(t, Options{Hooks: &Hooks{EmitStart: func(ctx context.Context, _ EmitInfo) context.Context {
			ctx, cancel := context.WithCancel(ctx)
			cancel()
			return ctx
		}}})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		result := make(chan error, 1)
		go func() { _, err := ask.EmitWithAck(bg, s, "v"); result <- err }()
		id := strings.TrimSuffix(strings.TrimPrefix(p.next(), "2"), `["ask","v"]`)
		f.waitStack("(*Socket).await", "select")
		p.send("3" + id + "[null,1]")
		require.NoError(t, receive(t, result))
	})

	// The answer is decoded by code of the application.
	t.Run("Goexit in UnmarshalJSON", func(t *testing.T) {
		o := &observer{}
		f, p, s := watchedSocket(t, o, Options{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = NewAckEvent[string, exiting]("ask").EmitWithAck(bg, s, "v")
		}()
		p.send("3" + strings.TrimSuffix(strings.TrimPrefix(p.next(), "2"), `["ask","v"]`) + "[null,1]")
		receive(t, done)
		require.Error(t, of[error](o.wait(t, "EmitEnd", 1)[0]))
		require.NoError(t, f.srv.Shutdown(bg))
		o.balanced(t)
	})
}

// exiting has a decoder that ends its goroutine.
type exiting struct{}

func (*exiting) UnmarshalJSON([]byte) error { runtime.Goexit(); return nil }

// TestEmitWithAckTimeout: a request whose answer does not come ends once, and a late answer ends
// it no second time.
func TestEmitWithAckTimeout(t *testing.T) {
	o := &observer{}
	f, p, s := watchedSocket(t, o, Options{AckTimeout: 20 * time.Millisecond})
	_, err := NewAckEvent[string, int]("ask").EmitWithAck(bg, s, "v")
	require.ErrorIs(t, err, ErrAckTimeout)
	p.send("3" + strings.TrimSuffix(strings.TrimPrefix(p.next(), "2"), `["ask","v"]`) + "[null,1]")
	p.alive()
	ends := o.find("EmitEnd")
	require.Len(t, ends, 1)
	require.ErrorIs(t, of[error](ends[0]), ErrAckTimeout)
	require.GreaterOrEqual(t, of[time.Duration](ends[0]), 20*time.Millisecond)
	require.NoError(t, f.srv.Shutdown(bg))
	o.balanced(t)
}

// TestSessionContextPropagates: the values of the request and of the start hooks reach the
// callbacks, and nothing but the end of the socket ends their context.
func TestSessionContextPropagates(t *testing.T) {
	type key string
	with := func(ctx context.Context, k key) context.Context {
		ctx, cancel := context.WithCancel(context.WithValue(ctx, k, "yes"))
		cancel() // it does not end the callback
		return ctx
	}
	opts := Options{Hooks: &Hooks{
		ConnectStart: func(ctx context.Context, _ SocketInfo) context.Context { return with(ctx, "connect") },
		EventStart:   func(ctx context.Context, _ EventInfo) context.Context { return with(ctx, "event") },
	}}
	opts.Engine.Hooks = &engineio.Hooks{
		HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context {
			return context.WithValue(ctx, key("handshake"), "yes")
		},
		SessionOpen: func(ctx context.Context, _ engineio.SessionInfo) context.Context {
			return context.WithValue(ctx, key("session"), "yes")
		},
	}
	f := start(t, opts, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), key("request"), "yes")))
		})
	})
	var mu sync.Mutex
	got := map[string]string{}
	see := func(where string, ctx context.Context) {
		mu.Lock()
		defer mu.Unlock()
		for _, k := range []key{"request", "handshake", "session", "connect", "event"} {
			if ctx.Value(k) != nil {
				got[where] += string(k) + " "
			}
		}
		if ctx.Err() != nil {
			got[where] += "done"
		}
	}
	n := f.namespace("/")
	f.use(n, func(ctx context.Context, s *Socket, _ json.RawMessage) error {
		see("Use", ctx)
		see("Context", s.Context())
		return nil
	})
	f.onConnect(n, func(ctx context.Context, _ *Socket) error { see("OnConnect", ctx); return nil })
	handling := make(chan context.Context, 1)
	require.NoError(t, news.Handle(n, func(ctx context.Context, _ *Socket, _ string) error {
		see("handler", ctx)
		handling <- ctx
		<-ctx.Done()
		return nil
	}))
	f.raw(n, func(ctx context.Context, _ *Socket, _ RawEvent) error { see("OnRaw", ctx); return errPrivate })
	require.NoError(t, n.OnError(func(ctx context.Context, _ *Socket, _ error) { see("OnError", ctx) }))
	left := make(chan struct{})
	require.NoError(t, n.OnDisconnect(func(ctx context.Context, _ *Socket, _ string) { see("OnDisconnect", ctx); close(left) }))

	p := f.dial(nil)
	s := f.connect(p, "/")
	p.send(`2["other"]`)
	p.send(`2["news","v"]`)
	ctx := receive(t, handling)
	require.NoError(t, ctx.Err())
	require.NoError(t, s.Disconnect())
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	receive(t, left)
	mu.Lock()
	defer mu.Unlock()
	const session = "request handshake session "
	require.Equal(t, map[string]string{
		"Context": session, "Use": session + "connect ", "OnConnect": session + "connect ",
		"handler": session + "event ", "OnRaw": session + "event ", "OnError": session + "event ", "OnDisconnect": session,
	}, got)
}

// TestRefusedHandshakeHooks: from the start of Shutdown on, a handshake is answered 503 and has
// the hooks and the record of any rejected one, while the open sessions are served.
func TestRefusedHandshakeHooks(t *testing.T) {
	ownLogging(t, slog.DiscardHandler)
	o, log := &observer{}, newSink(slog.LevelDebug)
	opts := Options{Logger: slog.New(log)}
	o.watch(&opts)
	f := start(t, opts)
	n := f.namespace("/")
	h := newHold(t)
	require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, _ string) { _ = h.run(ctx, s) }))
	p, _ := f.connectPoller()
	ended := make(chan error, 1)
	go func() { ended <- f.srv.Shutdown(bg) }()
	receive(t, h.entered)

	for i, tr := range []string{"polling", "websocket"} {
		w := httptest.NewRecorder()
		f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport="+tr, nil))
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		require.Len(t, o.find("HandshakeStart"), i+2)
		require.Len(t, o.find("RequestRejected"), i+1)
		require.Equal(t, engineio.RejectServerClosed, of[string](o.find("RequestRejected")[i]))
		end := o.find("HandshakeEnd")
		require.Len(t, end, i+2)
		require.Equal(t, engineio.HandshakeResultClosed, of[engineio.HandshakeResult](end[i+1]).Result)
		require.Equal(t, tr, of[engineio.SessionInfo](end[i+1]).Transport)
		require.Len(t, log.find("engineio: request rejected", "reason", "server closed", "transport", tr), 1)
	}
	// Neither a preflight nor a request of a session is a handshake.
	w := httptest.NewRecorder()
	f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodOptions, "/socket.io/?EIO=4&transport=polling", nil))
	require.Equal(t, http.StatusOK, w.Code)
	status, _ := p.get()
	require.NotEqual(t, http.StatusServiceUnavailable, status)
	require.Len(t, o.find("HandshakeStart"), 3)

	h.open()
	require.NoError(t, receive(t, ended))
	require.Len(t, o.find("SessionOpen"), 1)
	o.balanced(t)

	w = httptest.NewRecorder()
	(*Server)(nil).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
}

// TestNoBadKeyAttrs: every record of a server, of either layer and at each level, has a message, a
// level and keys that package logger documents, and those of a session its ID.
func TestNoBadKeyAttrs(t *testing.T) {
	ownLogging(t, slog.DiscardHandler)
	h := &keyChecker{messages: map[string]bool{}}
	everyHook(t, &observer{}, h)
	h.mu.Lock()
	defer h.mu.Unlock()
	require.Empty(t, h.problems)
	for hook, message := range hookRecords {
		require.True(t, h.messages[message], "%s of %s", message, hook)
	}
	require.True(t, h.messages["socketio: handler error"])
}

var (
	messagePattern = regexp.MustCompile(`^(engineio|socketio|logger): [a-z][a-z0-9 ]*$`)
	recordKeys     = strings.Fields(`sid nsp err transport remote_addr reason duration event ack_id type value
		result from to dir pkt_type frame bytes payload rtt
		handler_found recipients published rooms except local kind`)
	// The records of a session, of the two layers.
	sessionRecords = regexp.MustCompile(`^(engineio: (session|upgrade (start|end)|packet|ping|pong)|socketio: (namespace|disconnect|event|emit|message|ack|handler|unhandled|packet))`)
)

// keyChecker is a slog.Handler that checks each record.
type keyChecker struct {
	mu       sync.Mutex
	messages map[string]bool
	problems []string
}

func (h *keyChecker) Enabled(context.Context, slog.Level) bool { return true }
func (h *keyChecker) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *keyChecker) WithGroup(string) slog.Handler            { return h }

func (h *keyChecker) Handle(_ context.Context, r slog.Record) error {
	seen := map[string]int{}
	h.mu.Lock()
	defer h.mu.Unlock()
	bad := func(what string) { h.problems = append(h.problems, what+" of "+r.Message) }
	r.Attrs(func(a slog.Attr) bool {
		seen[a.Key]++
		if !slices.Contains(recordKeys, a.Key) || seen[a.Key] > 1 {
			bad("key " + a.Key)
		}
		return true
	})
	if seen["sid"] == 0 && sessionRecords.MatchString(r.Message) {
		bad("no sid")
	}
	if !messagePattern.MatchString(r.Message) {
		bad("message")
	}
	if !slices.Contains([]slog.Level{logger.LevelTrace, slog.LevelDebug, slog.LevelWarn}, r.Level) {
		bad(r.Level.String())
	}
	h.messages[r.Message] = true
	return nil
}

// TestEventName: the name of the hooks is that of the parser.
func TestEventName(t *testing.T) {
	for _, data := range []string{
		`["a"]`, ` [ "a" , 1]`, `["a\"b\\",1]`, `["\u00e9é"]`, `[""]`, `[7]`, `[ 7.50 ,1]`, "[\"\xff\"]",
	} {
		name, _, err := parser.EventArguments(event(data))
		require.NoError(t, err, data)
		require.Equal(t, name, eventName([]byte(data)), data)
	}
	for _, data := range []string{``, `[`, `["a`, `["a\`, `{`, `x`} {
		require.Empty(t, eventName([]byte(data)), data)
	}
}
