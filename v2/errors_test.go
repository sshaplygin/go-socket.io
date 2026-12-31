package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// failedCall is one call of OnError.
type failedCall struct {
	ctx context.Context
	s   *Socket
	err error
}

type failedCalls chan failedCall

func (c failedCalls) run(ctx context.Context, s *Socket, err error) { c <- failedCall{ctx, s, err} }

// none requires that OnError was not called again. The callers wait for the end of the tasks
// and the workers before.
func (c failedCalls) none(t testing.TB) {
	t.Helper()
	select {
	case got := <-c:
		t.Fatalf("OnError was called with %q", got.err)
	default:
	}
}

func (f *fixture) onError(n *Namespace) failedCalls {
	f.t.Helper()
	c := make(failedCalls, 256)
	require.NoError(f.t, n.OnError(c.run))
	return c
}

var errPrivate = errors.New("private")

func TestOnError(t *testing.T) {
	// The rows of the events of the table in ROADMAP 2.3, Callbacks, each without and with an
	// acknowledgement ID, with and without an OnError.
	t.Run("events", func(t *testing.T) {
		const handler, unhandled = "socketio: handler error", "socketio: unhandled error"
		tests := []struct {
			name, nsp, args string
			reply           string
			err             string // the text for OnError
			message, logged string // of the record, with its err; "" for that of OnError
			askedOnly       bool   // the failure needs an acknowledgement ID
		}{
			{name: "handler of an Event", nsp: "/", args: `["event","fail"]`, reply: internalReply,
				err: "private", message: handler + " nsp=/ event=event"},
			{name: "handler of an AckEvent", nsp: "/", args: `["ack","fail"]`, reply: internalReply,
				err: "private", message: handler + " nsp=/ event=ack"},
			{name: "OnRaw", nsp: "/raw", args: `["any"]`, reply: internalReply,
				err: "private", message: handler + " nsp=/raw event=any"},
			{name: "payload", nsp: "/", args: `["event",7]`, reply: invalidReply,
				err:     `socketio: the payload of the event "event": parser: invalid Socket.IO packet: json: cannot unmarshal number into Go value of type string`,
				message: unhandled + " nsp=/",
				logged:  `socketio: the payload of the event "event": parser: invalid Socket.IO packet: no string at byte 1`},
			{name: "unknown event", nsp: "/", args: `["who"]`, reply: unknownReply,
				err: `socketio: no handler for the event "who"`, message: unhandled + " nsp=/"},
			{name: "result", nsp: "/", args: `["large"]`, reply: internalReply,
				err:     `socketio: the result of the event "large": socketio: message too large: parser: message exceeds byte limit`,
				message: unhandled + " nsp=/", askedOnly: true},
		}
		for _, registered := range []bool{true, false} {
			t.Run(fmt.Sprintf("OnError=%t", registered), func(t *testing.T) {
				overTransports(t, func(t *testing.T, tr transport.Transport) {
					f := start(t, Options{MaxEventBytes: 512})
					root, raw := f.namespace("/"), f.namespace("/raw")
					fail := func(v string) error {
						if v == "fail" {
							return errPrivate
						}
						return nil
					}
					require.NoError(t, NewEvent[string]("event").Handle(root, func(_ context.Context, _ *Socket, v string) error { return fail(v) }))
					require.NoError(t, NewAckEvent[string, string]("ack").Handle(root, func(_ context.Context, _ *Socket, v string) (string, error) { return v, fail(v) }))
					require.NoError(t, NewAckEvent[struct{}, string]("large").Handle(root, func(context.Context, *Socket, struct{}) (string, error) {
						return strings.Repeat("x", 600), nil
					}))
					f.raw(raw, func(context.Context, *Socket, RawEvent) error { return errPrivate })
					calls, level := make(failedCalls, 8), "WARN "
					if registered {
						level = "DEBUG "
						require.NoError(t, root.OnError(calls.run))
						require.NoError(t, raw.OnError(calls.run))
					}
					p := f.dial(tr)
					sockets := map[string]*Socket{"/": f.connect(p, "/"), "/raw": f.connect(p, "/raw")}
					records := 0
					for _, tt := range tests {
						prefix := strings.TrimPrefix(tt.nsp, "/")
						if prefix != "" {
							prefix = "/" + prefix + ","
						}
						for _, asked := range []bool{false, true} {
							if !asked && tt.askedOnly {
								continue
							}
							what := fmt.Sprintf("%s, asked=%t", tt.name, asked)
							if asked {
								p.send("2" + prefix + "7" + tt.args)
								require.Equal(t, "3"+prefix+"7"+tt.reply, p.next(), what)
							} else {
								p.send("2" + prefix + tt.args)
							}
							if registered {
								got := receive(t, calls)
								require.Same(t, sockets[tt.nsp], got.s, what)
								require.Equal(t, got.s.Context(), got.ctx, what)
								require.EqualError(t, got.err, tt.err, what)
							}
							records++
							f.logged(records)
							f.idle()
							calls.none(t)
							all := f.log.all()
							require.Len(t, all, records, what)
							text := tt.logged
							if text == "" {
								text = tt.err
							}
							require.Equal(t, level+tt.message+" err="+text, all[records-1], what)
						}
					}
				})
			})
		}
	})

	// The answer is queued before OnError runs, and a blocked OnError holds back the next event
	// and nothing else: not the reader, not an acknowledgement, not the other sockets.
	t.Run("blocked", func(t *testing.T) {
		f := start(t, Options{Engine: engineio.Options{PingInterval: 10 * time.Millisecond, PingTimeout: time.Hour}})
		n, other := f.namespace("/"), f.namespace("/other")
		h := newHold(t)
		require.NoError(t, n.OnError(func(ctx context.Context, s *Socket, _ error) { _ = h.run(ctx, s) }))
		f.raw(other, func(ctx context.Context, _ *Socket, e RawEvent) error { return e.Ack.Respond(ctx, parser.Arguments{}) })
		left := f.onDisconnect(n)
		p := f.poller()
		require.Equal(t, http.StatusOK, p.post("40", "40/other,"))
		// answers returns the next packets that are no PING, in any order of the responses.
		answers := func(count int) (got []string) {
			for len(got) < count {
				got = append(got, p.poll()...)
			}
			return got
		}
		answers(2)
		s := f.socket(f.session(p.sid), "/")
		require.Equal(t, http.StatusOK, p.post(`420["first"]`))
		require.Equal(t, []string{"430" + unknownReply}, answers(1))
		require.Same(t, s, h.next())
		done := request(bg, s, "question")
		require.Equal(t, []string{`420["ask","question"]`}, answers(1))
		require.Equal(t, http.StatusOK, p.post(`430[null,"answer"]`, `421["second"]`, `42/other,0["x"]`))
		require.Equal(t, answer{"answer", nil}, receive(t, done))
		require.Equal(t, []string{`43/other,0[]`}, answers(1), "the event behind OnError has been handled")
		for pings := 0; pings < 5; pings++ {
			require.Equal(t, []string{"2"}, p.raw())
			require.Equal(t, http.StatusOK, p.post("3"))
		}
		f.waitingEvents(s, 1)

		// OnDisconnect waits for OnError as for a handler, and Shutdown for both.
		shutdown := make(chan error, 1)
		go func() { shutdown <- f.srv.Shutdown(bg) }()
		receive(t, s.Context().Done())
		f.waited()
		left.none(t)
		h.let(nil)
		require.Equal(t, "/ server shutting down", receive(t, left))
		require.NoError(t, receive(t, shutdown))
		require.Empty(t, h.entered, "the event that waited has run")
	})

	t.Run("OnConnect", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
			n := f.namespace("/")
			f.onConnect(n, func(context.Context, *Socket) error { return errPrivate })
			h, calls := newHold(t), make(failedCalls, 8)
			require.NoError(t, n.OnError(func(ctx context.Context, s *Socket, err error) { calls.run(ctx, s, err); _ = h.run(ctx, s) }))
			left := f.onDisconnect(n)
			silent := f.namespace("/silent")
			f.onConnect(silent, func(context.Context, *Socket) error { return errPrivate })
			p := f.dial(tr)
			p.send("0")
			require.Equal(t, `4{"message":"private"}`, p.next(), "the client is answered before OnError")
			s := h.next()
			got := receive(t, calls)
			require.Same(t, s, got.s)
			require.Equal(t, errPrivate, got.err)
			require.Error(t, got.ctx.Err(), "the CONNECT has ended")
			_, bounded := got.ctx.Deadline()
			require.True(t, bounded, "the context of OnConnect")
			require.False(t, s.Connected())
			f.slots(s.ses, 1, 0) // that of OnError
			h.let(nil)
			f.settled(s.ses)
			p.send("0/silent,")
			require.Equal(t, `4/silent,{"message":"private"}`, p.next())
			f.settled(s.ses)
			f.idle()
			calls.none(t)
			left.none(t)
			require.Empty(t, f.log.all(), "the client has the error, and no record tells it")
		})
	})

	// When the task ended without an answer, OnError does not get the error of the context,
	// which only repeats that end. OnDisconnect follows a nil error, as ever.
	t.Run("OnConnect without an answer", func(t *testing.T) {
		cause := errors.New("cause")
		results := map[string]struct {
			result   func(ctx context.Context) error
			reported bool
		}{
			"nil":                 {func(context.Context) error { return nil }, false},
			"context":             {func(ctx context.Context) error { return ctx.Err() }, false},
			"wrapped context":     {func(ctx context.Context) error { return fmt.Errorf("query: %w", ctx.Err()) }, false},
			"another":             {func(context.Context) error { return errPrivate }, true},
			"another and context": {func(ctx context.Context) error { return errors.Join(errPrivate, ctx.Err()) }, false},
		}
		ends := map[string]struct {
			reason string
			end    func(f *fixture, p *peer)
		}{
			"lost session": {"transport close", func(_ *fixture, p *peer) { _ = p.conn.Close() }},
			"DISCONNECT":   {leftFirst, func(_ *fixture, p *peer) { p.send("1") }},
			"violation":    {"parse error", func(_ *fixture, p *peer) { p.send("1/none,") }},
			"Shutdown":     {"server shutting down", func(f *fixture, _ *peer) { go func() { _ = f.srv.Shutdown(bg) }() }},
			"Close":        {"server shutting down", func(f *fixture, _ *peer) { _ = f.srv.Close() }},
		}
		for name, end := range ends {
			for result, tt := range results {
				t.Run(name+"/"+result, func(t *testing.T) {
					f := start(t, Options{ConnectTimeout: time.Hour})
					n := f.namespace("/")
					h := newHold(t)
					var returned error
					f.onConnect(n, func(ctx context.Context, s *Socket) error {
						_ = h.run(ctx, s)
						returned = tt.result(ctx)
						return returned
					})
					calls, left := f.onError(n), f.onDisconnect(n)
					p := f.dial(nil)
					p.send("0")
					s := h.next()
					end.end(f, p)
					f.endedFor(s, end.reason)
					h.let(nil)
					f.idle()
					if tt.reported {
						got := receive(t, calls)
						require.Same(t, s, got.s)
						require.Equal(t, returned, got.err)
					}
					calls.none(t)
					if result == "nil" {
						require.Equal(t, "/ "+end.reason, receive(t, left))
					}
					left.none(t)
				})
			}
		}

		// The cause of the context counts as its error.
		s := &Socket{reason: leftFirst, ended: true}
		ctx, cancel := context.WithCancelCause(bg)
		cancel(cause)
		require.NoError(t, (&connectTask{s: s, ctx: ctx, called: true, err: fmt.Errorf("wrapped: %w", cause)}).failure())
		require.Equal(t, errPrivate, (&connectTask{s: s, ctx: ctx, called: true, err: errPrivate}).failure())
	})

	// The deadline is a rejection that the application has caused, so OnError always gets it,
	// once OnConnect has returned, inside the slot of the task and before OnDisconnect.
	t.Run("OnConnect after its deadline", func(t *testing.T) {
		for name, result := range map[string]func(context.Context) error{
			"nil":     func(context.Context) error { return nil },
			"context": func(ctx context.Context) error { return ctx.Err() },
			"another": func(context.Context) error { return errPrivate },
		} {
			t.Run(name, func(t *testing.T) {
				atDeadline(t, 50*time.Millisecond, func(t *testing.T, timeout time.Duration) bool {
					f := start(t, Options{ConnectTimeout: timeout})
					n := f.namespace("/")
					h := newHold(t)
					f.onConnect(n, func(ctx context.Context, s *Socket) error { _ = h.run(ctx, s); return result(ctx) })
					order := make(chan string, 4)
					require.NoError(t, n.OnError(func(_ context.Context, s *Socket, err error) {
						s.ses.mu.Lock()
						defer s.ses.mu.Unlock()
						order <- fmt.Sprintf("OnError %v, slots=%d", err, len(s.ses.tasks))
					}))
					require.NoError(t, n.OnDisconnect(func(_ context.Context, _ *Socket, reason string) { order <- "OnDisconnect " + reason }))
					p := f.dial(nil)
					p.send("0")
					s, got := h.nextOr(p)
					if s == nil {
						require.Equal(t, "4"+deadlineError, got)
						f.idle()
						require.Empty(t, order, "OnConnect did not run")
						return false
					}
					require.Equal(t, "4"+deadlineError, p.next())
					require.Empty(t, order, "before OnConnect has returned")
					h.let(nil)
					f.idle()
					want := []string{"OnError context deadline exceeded, slots=1", "OnDisconnect connect timeout"}
					switch name {
					case "context":
						want = want[:1]
					case "another":
						want = []string{"OnError private, slots=1"}
					}
					close(order)
					var calls []string
					for call := range order {
						calls = append(calls, call)
					}
					require.Equal(t, want, calls)
					require.Empty(t, f.log.all())
					p.alive() // the late return was not answered
					return true
				})
			})
		}
	})

	// The rows with "no" in the column OnError. A record stays WARN, and an error that somebody
	// has got has none.
	t.Run("not called", func(t *testing.T) {
		tests := []struct {
			name    string
			options Options
			run     func(t *testing.T, f *fixture, n *Namespace, p *peer, h *hold)
			reason  string // "" when the socket goes on
			record  string // "" for none
		}{
			{"middleware", Options{}, func(t *testing.T, f *fixture, _ *Namespace, p *peer, _ *hold) {
				denied := f.namespace("/denied")
				f.use(denied, func(context.Context, *Socket, json.RawMessage) error { return errPrivate })
				calls := f.onError(denied)
				p.send("0/denied,")
				require.Equal(t, `4/denied,{"message":"private"}`, p.next())
				f.idle()
				calls.none(t)
			}, "", ""},
			{"errors of the caller", Options{MaxPendingAcks: 1, MaxEventBytes: 256}, func(t *testing.T, _ *fixture, n *Namespace, p *peer, _ *hold) {
				s := n.socketsNow()[0]
				require.Error(t, NewEvent[unencodable]("x").Emit(bg, s, unencodable{}))
				require.ErrorIs(t, NewEvent[string]("x").Emit(bg, s, strings.Repeat("x", 256)), ErrMessageTooLarge)
				ctx, cancel := context.WithCancel(bg)
				first := request(ctx, s, "a")
				require.Equal(t, `20["ask","a"]`, p.next())
				require.ErrorIs(t, receive(t, request(bg, s, "b")).err, ErrTooManyPendingAcks)
				cancel()
				require.ErrorIs(t, receive(t, first).err, context.Canceled)
			}, "", ""},
			{"outbound overflow", Options{OutboundQueueBytes: 16 << 10}, func(t *testing.T, _ *fixture, n *Namespace, _ *peer, _ *hold) {
				err := n.socketsNow()[0].SendPacket(bg, event(`["`+strings.Repeat("x", 16<<10)+`"]`))
				require.ErrorIs(t, err, ErrWriteBufferFull)
			}, reasonWriteBufferFull, "nsp=/ err=" + ErrWriteBufferFull.Error()},
			{"handler queue overflow", Options{HandlerQueueEvents: 1}, func(_ *testing.T, _ *fixture, _ *Namespace, p *peer, h *hold) {
				p.send(`2["hold"]`)
				h.next()
				p.send(`2["hold"]`)
				p.send(`2["hold"]`)
			}, reasonHandlerQueueFull, "nsp=/ err=" + errHandlerQueueFull.Error()},
			{"ended sockets", Options{}, func(_ *testing.T, f *fixture, _ *Namespace, p *peer, h *hold) {
				blocked := f.namespace("/blocked")
				f.raw(blocked, func(ctx context.Context, s *Socket, _ RawEvent) error { return h.run(ctx, s) })
				for range maxOutlived + 1 {
					f.connect(p, "/blocked")
					p.send(`2/blocked,["x"]`)
					h.next()
					p.send("1/blocked,")
				}
			}, reasonHandlerQueueFull, "nsp=/blocked err=" + errEndedSockets.Error()},
			{"wait for a slot", Options{MaxConcurrentConnects: 1, ConnectTimeout: 50 * time.Millisecond}, func(t *testing.T, f *fixture, _ *Namespace, p *peer, h *hold) {
				blocked := f.namespace("/blocked")
				f.use(blocked, h.middleware)
				p.send("0/blocked,")
				h.next()
				require.Equal(t, "4/blocked,"+deadlineError, p.next())
				p.send("0/blocked,")
			}, reasonHandlerQueueFull, "nsp=/blocked err=" + errConnectWait.Error()},
			{"unknown namespace", Options{}, func(t *testing.T, _ *fixture, _ *Namespace, p *peer, _ *hold) {
				p.send("0/none,")
				require.Equal(t, `4/none,{"message":"Invalid namespace"}`, p.next())
			}, "", "nsp=/none err=Invalid namespace"},
			{"refused CONNECT", Options{HandlerQueueBytes: 16}, func(t *testing.T, f *fixture, _ *Namespace, p *peer, _ *hold) {
				f.namespace("/b")
				p.send(`0/b,{"token":"0123456789"}`)
				require.Equal(t, "4/b,"+refusedError, p.next())
			}, "", "nsp=/b err=" + errTooManyConnects.Error()},
			{"parse error", Options{}, func(_ *testing.T, _ *fixture, _ *Namespace, p *peer, _ *hold) {
				p.send("0")
			}, reasonParseError, "nsp=/ err=" + errConnected.Error()},
			{"refused by the transport", Options{Engine: engineio.Options{Transports: []transport.Transport{
				struct{ *websocket.Transport }{&websocket.Transport{MaxPayload: 512}},
			}}}, func(t *testing.T, _ *fixture, n *Namespace, _ *peer, _ *hold) {
				require.NoError(t, n.socketsNow()[0].SendPacket(bg, event(`["`+strings.Repeat("x", 512)+`"]`)))
			}, reasonTransportError, "err=" + websocket.ErrTooLarge.Error()},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				f := start(t, tt.options)
				n := f.namespace("/")
				h := newHold(t)
				require.NoError(t, NewEvent[struct{}]("hold").Handle(n, func(ctx context.Context, s *Socket, _ struct{}) error { return h.run(ctx, s) }))
				calls, left := f.onError(n), f.onDisconnect(n)
				p := f.dial(nil)
				s := f.connect(p, "/")
				tt.run(t, f, n, p, h)
				if tt.record != "" {
					// Those of the packets that were dropped are DEBUG.
					require.Contains(t, f.logged(1), "WARN socketio: unhandled error "+tt.record)
				}
				if tt.reason != "" {
					f.endedFor(s, tt.reason)
				}
				h.open()
				if tt.reason != "" {
					require.Equal(t, "/ "+tt.reason, receive(t, left))
				}
				f.idle()
				calls.none(t)
				left.none(t)
				if tt.record == "" {
					require.Empty(t, f.log.all())
				}
			})
		}
	})

	// One socket is one pointer for every callback.
	t.Run("same socket", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		seen := make(chan *Socket, 8)
		f.use(n, func(_ context.Context, s *Socket, _ json.RawMessage) error { seen <- s; return nil })
		f.onConnect(n, func(_ context.Context, s *Socket) error { seen <- s; return nil })
		f.raw(n, func(_ context.Context, s *Socket, _ RawEvent) error { seen <- s; return errPrivate })
		require.NoError(t, n.OnError(func(_ context.Context, s *Socket, _ error) { seen <- s }))
		require.NoError(t, n.OnDisconnect(func(_ context.Context, s *Socket, _ string) { seen <- s }))
		p := f.dial(nil)
		var before *Socket
		for range 2 {
			s := f.connect(p, "/")
			require.NotSame(t, before, s)
			before = s
			p.send(`20["x"]`)
			require.Equal(t, `30`+internalReply, p.next())
			f.idle() // OnError has returned, else the event could be the last call
			p.send("1")
			for range 5 {
				require.Same(t, s, receive(t, seen))
			}
		}
	})

	t.Run("registration", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		p := f.dial(nil)
		old := f.connect(p, "/")
		require.ErrorIs(t, n.OnError(nil), errNilCallback)
		calls := f.onError(n)
		require.ErrorIs(t, n.OnError(calls.run), errAlreadyRegistered)
		p.send(`20["x"]`)
		require.Equal(t, `30`+unknownReply, p.next())
		f.idle()
		calls.none(t) // the socket has connected before the registration
		require.True(t, strings.HasPrefix(f.logged(1)[0], "WARN "))
		next := f.connect(f.dial(nil), "/")
		require.NotSame(t, old, next)
		require.NotNil(t, next.calls.onError)
		require.NoError(t, f.srv.Close())
		for name, n := range map[string]*Namespace{"closed": n, "nil": nil, "zero": {}} {
			require.ErrorIs(t, n.OnError(calls.run), ErrNamespaceClosed, name)
		}
	})

	// It can use the socket and the server: no lock is held.
	t.Run("ends", func(t *testing.T) {
		for name, end := range map[string]func(f *fixture, s *Socket) error{
			"Disconnect": func(_ *fixture, s *Socket) error { return s.Disconnect() },
			"Close":      func(f *fixture, _ *Socket) error { return f.srv.Close() },
		} {
			t.Run(name, func(t *testing.T) {
				f := start(t, Options{})
				n := f.namespace("/")
				result := make(chan error, 1)
				require.NoError(t, n.OnError(func(ctx context.Context, s *Socket, _ error) {
					result <- errors.Join(s.Join("room"), s.SendPacket(ctx, event(`["x"]`)), end(f, s))
				}))
				left := f.onDisconnect(n)
				p := f.dial(nil)
				s := f.connect(p, "/")
				p.send(`2["x"]`)
				require.NoError(t, receive(t, result))
				receive(t, left)
				f.quiet(s.ses, s)
			})
		}
	})

	// runtime.Goexit in OnError ends neither the worker nor the CONNECT task.
	t.Run("Goexit", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1})
		n := f.namespace("/")
		require.NoError(t, NewEvent[struct{}]("next").Handle(n, func(context.Context, *Socket, struct{}) error { return nil }))
		calls := make(failedCalls, 8)
		exit := func(ctx context.Context, s *Socket, err error) { calls.run(ctx, s, err); runtime.Goexit() }
		require.NoError(t, n.OnError(exit))
		left := f.onDisconnect(n)
		p := f.dial(nil)
		s := f.connect(p, "/")
		p.send(`20["unknown"]`)
		p.send(`21["next"]`)
		require.Equal(t, `30`+unknownReply, p.next())
		require.Equal(t, `31[null]`, p.next())
		f.quiet(s.ses, s)
		require.EqualError(t, receive(t, calls).err, `socketio: no handler for the event "unknown"`)
		calls.none(t)
		require.Equal(t, []string{`DEBUG socketio: unhandled error nsp=/ err=socketio: no handler for the event "unknown"`}, f.log.all())
		p.send("1")
		require.Equal(t, "/ "+leftFirst, receive(t, left))

		rejecting := f.namespace("/rejecting")
		f.onConnect(rejecting, func(context.Context, *Socket) error { return errPrivate })
		require.NoError(t, rejecting.OnError(exit))
		for range 2 {
			p.send("0/rejecting,")
			require.Equal(t, `4/rejecting,{"message":"private"}`, p.next())
			require.Equal(t, errPrivate, receive(t, calls).err)
		}
		f.settled(s.ses)
		f.idle()
		require.NoError(t, f.srv.Shutdown(bg), "no worker and no task is missing")
	})

	// The other steps of a CONNECT task go on too when code of the application ends the
	// goroutine in one of them.
	t.Run("Goexit in a CONNECT task", func(t *testing.T) {
		exits := textError(func() string { runtime.Goexit(); return "" })
		for name, tt := range map[string]struct {
			onConnect func() error
			log       string // the record in which the handler exits
			answer    string
			err       error
		}{
			"OnConnect": {func() error { runtime.Goexit(); return nil }, "", `4{"message":"` + errCallbackExited.Error() + `"}`, errCallbackExited},
			"Error":     {func() error { return &wrapped{exits} }, "", `4{"message":"` + errCallbackExited.Error() + `"}`, nil},
			"log": {func() error { return &ConnectError{"denied", []byte("not JSON")} }, "socketio: unhandled error",
				`4{"message":"denied"}`, &ConnectError{"denied", []byte("not JSON")}},
		} {
			t.Run(name, func(t *testing.T) {
				f := start(t, Options{MaxConcurrentConnects: 1})
				n := f.namespace("/")
				f.onConnect(n, func(context.Context, *Socket) error { return tt.onConnect() })
				calls, left := f.onError(n), f.onDisconnect(n)
				if tt.log != "" {
					f.log.watch(tt.log, runtime.Goexit)
				}
				p := f.dial(nil)
				p.send("0")
				require.Equal(t, tt.answer, p.next())
				got := receive(t, calls)
				if tt.err != nil {
					require.Equal(t, tt.err, got.err)
				} else {
					require.IsType(t, &wrapped{}, got.err)
				}
				f.idle()
				calls.none(t)
				left.none(t)
				f.settled(got.s.ses)
			})
		}
	})

	// The error of a payload quotes the payload. OnError gets all of it, a record none of it.
	t.Run("payload in a record", func(t *testing.T) {
		const marker = "s3cret"
		type when struct{ At time.Time }
		for _, registered := range []bool{true, false} {
			f := start(t, Options{})
			n := f.namespace("/")
			require.NoError(t, NewEvent[when]("time").Handle(n, func(context.Context, *Socket, when) error { return nil }))
			require.NoError(t, NewEvent[map[string]int8]("number").Handle(n, func(context.Context, *Socket, map[string]int8) error { return nil }))
			require.NoError(t, NewEvent[Args2[string, picky]]("own").Handle(n, func(context.Context, *Socket, Args2[string, picky]) error { return nil }))
			// A handler that returns the error of its own request.
			require.NoError(t, NewEvent[struct{}]("asks").Handle(n, func(ctx context.Context, s *Socket, _ struct{}) error {
				_, err := NewAckEvent[struct{}, time.Time]("when").EmitWithAck(ctx, s, struct{}{})
				return fmt.Errorf("wrapped: %w", err)
			}))
			calls, level := make(failedCalls, 8), "WARN "
			if registered {
				level = "DEBUG "
				require.NoError(t, n.OnError(calls.run))
			}
			p := f.dial(nil)
			f.connect(p, "/")
			const invalid = "parser: invalid Socket.IO packet: "
			for i, tt := range []struct{ args, answer, quoted, record string }{
				{`["time",{"At":"` + marker + `"}]`, "", marker,
					`socketio: unhandled error nsp=/ err=socketio: the payload of the event "time": ` + invalid + "no socketio.when"},
				{`["number",{"` + marker + `":123456}]`, "", "123456",
					`socketio: unhandled error nsp=/ err=socketio: the payload of the event "number": ` + invalid + "no int8 at byte 16"},
				{`["own","a","` + marker + `"]`, "", marker,
					`socketio: unhandled error nsp=/ err=socketio: the payload of the event "own": ` + invalid + "no socketio.Args2[string,github.com/sshaplygin/go-socket.io/v2.picky]"},
				{`["asks"]`, `30[null,"` + marker + `"]`, marker,
					"socketio: handler error nsp=/ event=asks err=socketio: invalid acknowledgement: " + invalid + "no time.Time"},
			} {
				p.send("2" + tt.args)
				if tt.answer != "" {
					require.Equal(t, `20["when"]`, p.next())
					p.send(tt.answer)
				}
				if registered {
					require.ErrorContains(t, receive(t, calls).err, tt.quoted)
				}
				all := f.logged(i + 1)
				require.Equal(t, level+tt.record, all[i])
				require.NotContains(t, all[i], marker)
				require.NotContains(t, all[i], "123456")
			}
			f.idle()
			calls.none(t)
		}
	})
}

// picky quotes in its error what it does not accept.
type picky struct{}

func (*picky) UnmarshalJSON(data []byte) error { return fmt.Errorf("picky: %s", data) }

// wrapped has the text of another error.
type wrapped struct{ error }

// socketsNow returns the sockets of n.
func (n *Namespace) socketsNow() (sockets []*Socket) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, s := range n.sockets {
		sockets = append(sockets, s)
	}
	return sockets
}

func TestAckError(t *testing.T) {
	require.EqualError(t, &AckError{"denied", "not you"}, "denied: not you")
	require.EqualError(t, &AckError{Code: "denied"}, "denied")

	// What a handler returns, and what the client gets. OnError gets the whole error.
	t.Run("handlers", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{MaxEventBytes: 256})
			n := f.namespace("/")
			var result error
			require.NoError(t, NewEvent[struct{}]("event").Handle(n, func(context.Context, *Socket, struct{}) error { return result }))
			require.NoError(t, NewAckEvent[struct{}, int]("ack").Handle(n, func(context.Context, *Socket, struct{}) (int, error) { return 7, result }))
			require.NoError(t, NewEvent[struct{}]("plain event").PlainAck().Handle(n, func(context.Context, *Socket, struct{}) error { return result }))
			require.NoError(t, NewAckEvent[struct{}, int]("plain ack").PlainAck().Handle(n, func(context.Context, *Socket, struct{}) (int, error) { return 7, result }))
			f.raw(n, func(context.Context, *Socket, RawEvent) error { return result })
			calls := f.onError(n)
			p := f.dial(tr)
			f.connect(p, "/")
			for name, tt := range map[string]struct {
				err   error
				reply string
			}{
				"AckError":       {&AckError{"denied", "not <you>"}, `[{"code":"denied","message":"not \u003cyou\u003e"}]`},
				"wrapped":        {fmt.Errorf("private: %w", &AckError{"denied", "not you"}), `[{"code":"denied","message":"not you"}]`},
				"joined":         {errors.Join(errPrivate, &AckError{Code: "denied"}), `[{"code":"denied","message":""}]`},
				"without a code": {&AckError{Message: "not you"}, internalReply},
				"over a limit":   {&AckError{"denied", strings.Repeat("x", 256)}, internalReply},
				"another":        {errPrivate, internalReply},
			} {
				result = tt.err
				for i, event := range []string{"event", "ack", "plain event", "plain ack", "raw"} {
					p.send(fmt.Sprintf(`2%d["%s"]`, i, event))
					require.Equal(t, fmt.Sprintf("3%d%s", i, tt.reply), p.next(), "%s, %s", name, event)
					require.Equal(t, tt.err, receive(t, calls).err)
					p.send(fmt.Sprintf(`2["%s"]`, event)) // without an acknowledgement ID
					require.Equal(t, tt.err, receive(t, calls).err)
				}
				f.idle()
			}
			p.alive() // nothing else was sent
		})
	})

	// The chain of the error is code of the application: one that ends the goroutine leaves
	// the client with the answer to a failed handler.
	t.Run("Goexit", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		f.raw(n, func(context.Context, *Socket, RawEvent) error { return exitingChain{} })
		p := f.dial(nil)
		s := f.connect(p, "/")
		p.send(`20["x"]`)
		require.Equal(t, "30"+internalReply, p.next())
		f.quiet(s.ses, s)
		require.Equal(t, []string{"WARN socketio: handler error nsp=/ event=x err=" + errCallbackExited.Error()}, f.log.all())
	})

	// EmitWithAck returns the failure as it arrived, and a handler that returns it passes it on.
	t.Run("EmitWithAck", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		require.NoError(t, NewAckEvent[string, string]("relay").Handle(n, func(ctx context.Context, s *Socket, v string) (string, error) {
			got, err := ask.EmitWithAck(ctx, s, v)
			if err != nil {
				return "", fmt.Errorf("relay: %w", err)
			}
			return got, nil
		}))
		p := f.dial(nil)
		s := f.connect(p, "/")
		done := request(bg, s, "a")
		require.Equal(t, `20["ask","a"]`, p.next())
		p.send(`30[{"code":"denied","message":"not you"}]`)
		require.Equal(t, &AckError{"denied", "not you"}, receive(t, done).err)
		p.send(`25["relay","b"]`)
		require.Equal(t, `21["ask","b"]`, p.next())
		p.send(`31[{"code":"denied","message":"nor b"}]`)
		require.Equal(t, `35[{"code":"denied","message":"nor b"}]`, p.next())
	})
}

type exitingChain struct{}

func (exitingChain) Error() string { return "exits" }
func (exitingChain) As(any) bool   { runtime.Goexit(); return false }

func TestPlainAck(t *testing.T) {
	event, ackEvent := NewEvent[int]("n"), NewAckEvent[int, int]("n")
	require.Equal(t, "n", event.PlainAck().Name())
	require.Equal(t, "n", ackEvent.PlainAck().Name())
	require.False(t, event.plain || ackEvent.plain, "PlainAck returns a copy")

	t.Run("handlers", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			n := f.namespace("/")
			require.NoError(t, NewEvent[string]("event").PlainAck().Handle(n, func(_ context.Context, _ *Socket, v string) error {
				if v == "fail" {
					return errPrivate
				}
				return nil
			}))
			require.NoError(t, NewAckEvent[string, string]("ack").PlainAck().Handle(n, func(_ context.Context, _ *Socket, v string) (string, error) {
				if v == "fail" {
					return "result", errPrivate
				}
				return v + "!", nil
			}))
			require.NoError(t, NewAckEvent[Args2[int, Binary], Args2[Binary, int]]("swap").PlainAck().Handle(n,
				func(_ context.Context, _ *Socket, v Args2[int, Binary]) (Args2[Binary, int], error) {
					return Args2[Binary, int]{v.Second, v.First}, nil
				}))
			require.NoError(t, NewAckEvent[struct{}, struct{}]("none").PlainAck().Handle(n, func(context.Context, *Socket, struct{}) (struct{}, error) {
				return struct{}{}, nil
			}))
			require.NoError(t, NewAckEvent[struct{}, unencodable]("unencodable").PlainAck().Handle(n, func(context.Context, *Socket, struct{}) (unencodable, error) {
				return unencodable{}, nil
			}))
			p := f.dial(tr)
			f.connect(p, "/")
			for _, tt := range []struct{ send, file, want string }{
				{`20["event","a"]`, "", `30[]`},
				{`21["event","fail"]`, "", `31` + internalReply},
				{`22["event",1]`, "", `32` + invalidReply},
				{`23["ack","a"]`, "", `33["a!"]`},
				{`24["ack","fail"]`, "", `34` + internalReply},
				{`25["ack",1]`, "", `35` + invalidReply},
				{`51-6["swap",1,{"_placeholder":true,"num":0}]`, "b", `61-6[{"_placeholder":true,"num":0},1]+b`},
				{`27["none"]`, "", `37[]`},
				{`28["unencodable"]`, "", `38` + internalReply},
			} {
				var files []string
				if tt.file != "" {
					files = []string{tt.file}
				}
				p.send(tt.send, files...)
				require.Equal(t, tt.want, p.next(), tt.send)
			}
			// Without an acknowledgement ID nothing is sent, whatever the end.
			for _, args := range []string{`["event","a"]`, `["event","fail"]`, `["ack","a"]`, `["ack","fail"]`, `["ack",1]`} {
				p.send("2" + args)
			}
			p.send(`29["ack","last"]`)
			require.Equal(t, `39["last!"]`, p.next())
		})
	})

	t.Run("EmitWithAck", func(t *testing.T) {
		text := func(values ...string) parser.Arguments {
			var a parser.Arguments
			for _, v := range values {
				a.Values = append(a.Values, []byte(v))
			}
			return a
		}
		one := func(reply parser.Arguments) (any, error) {
			return NewAckEvent[int, any]("n").PlainAck().EmitWithAck(bg, &fakeEndpoint{reply: reply}, 1)
		}
		denied := &AckError{"denied", "not you"}
		for _, tt := range []struct {
			reply string
			want  any
			err   error
		}{
			{`"yes"`, "yes", nil},
			{`null`, nil, nil},
			{`{"code":"denied","message":"not you"}`, nil, denied},
			{` { "message" : "not you", "code":"denied" } `, nil, denied},
			{`{"code":"denied"}`, map[string]any{"code": "denied"}, nil},
			{`{"code":"denied","message":"not you","more":1}`, map[string]any{"code": "denied", "message": "not you", "more": 1.0}, nil},
			{`{"code":7,"message":"not you"}`, map[string]any{"code": 7.0, "message": "not you"}, nil},
			{`{"code":"denied","message":null}`, map[string]any{"code": "denied", "message": nil}, nil},
			{`{"Code":"denied","message":"not you"}`, map[string]any{"Code": "denied", "message": "not you"}, nil},
			{`[{"code":"denied","message":"not you"}]`, []any{map[string]any{"code": "denied", "message": "not you"}}, nil},
		} {
			got, err := one(text(tt.reply))
			if tt.err != nil {
				require.Equal(t, tt.err, err, tt.reply)
				continue
			}
			require.NoError(t, err, tt.reply)
			require.Equal(t, tt.want, got, tt.reply)
		}
		_, err := one(text())
		require.ErrorIs(t, err, parser.ErrArity)
		_, err = one(text("1", "2"))
		require.ErrorIs(t, err, parser.ErrArity)

		pair, err := NewAckEvent[int, Args2[Binary, int]]("n").PlainAck().EmitWithAck(bg, &fakeEndpoint{reply: parser.Arguments{
			Values: []json.RawMessage{parser.Placeholder(0), []byte("7")}, Attachments: [][]byte{[]byte("b")},
		}}, 1)
		require.NoError(t, err)
		require.Equal(t, Args2[Binary, int]{Binary("b"), 7}, pair)

		none := NewAckEvent[int, struct{}]("n").PlainAck()
		for _, reply := range []parser.Arguments{text(), text("1", "2")} {
			_, err = none.EmitWithAck(bg, &fakeEndpoint{reply: reply}, 1)
			require.NoError(t, err)
		}
		_, err = none.EmitWithAck(bg, &fakeEndpoint{reply: text(`{"code":"denied","message":"not you"}`)}, 1)
		require.Equal(t, denied, err)
	})
}

func TestConnectError(t *testing.T) {
	// room is what the answer of the server can have at most, with the name of its namespace.
	const envelope, room = `{"message":"no","data":}`, controlBytes - 2 // the type of the packet and a comma
	fits := `"` + strings.Repeat("x", room-len(envelope)-2) + `"`
	tests := []struct {
		name, answer string
		err          error
		omitted      string // the end of the record, "" for none
	}{
		{"data", `{"message":"no","data":{"retry":7}}`, &ConnectError{"no", []byte(`{"retry":7}`)}, ""},
		{"null", `{"message":"no","data":null}`, &ConnectError{"no", []byte(`null`)}, ""},
		{"none", `{"message":"no"}`, &ConnectError{Message: "no"}, ""},
		{"wrapped", `{"message":"sorry: no","data":1}`, fmt.Errorf("sorry: %w", &ConnectError{"no", []byte("1")}), ""},
		{"not JSON", `{"message":"no"}`, &ConnectError{"no", []byte(`{`)}, "unexpected end of JSON input"},
		{"not UTF-8", `{"message":"no"}`, &ConnectError{"no", []byte("\"\xff\"")}, "parser: invalid Socket.IO packet"},
		{"fits", `{"message":"no","data":` + fits + `}`, &ConnectError{"no", []byte(fits)}, ""},
		{"too large", `{"message":"no"}`, &ConnectError{"no", []byte(`"x` + fits[1:])}, "socketio: message too large: parser: message exceeds byte limit"},
		{"too large once escaped", `{"message":"no"}`, &ConnectError{"no", []byte(`"` + strings.Repeat("<", 2000) + `"`)},
			"socketio: message too large: parser: message exceeds byte limit"},
	}
	for _, in := range []string{"middleware", "OnConnect"} {
		t.Run(in, func(t *testing.T) {
			overTransports(t, func(t *testing.T, tr transport.Transport) {
				f := start(t, Options{})
				n := f.namespace("/b")
				var result error
				if in == "middleware" {
					f.use(n, func(context.Context, *Socket, json.RawMessage) error { return result })
				} else {
					f.onConnect(n, func(context.Context, *Socket) error { return result })
				}
				calls := f.onError(n)
				p := f.dial(tr)
				ses := f.opened(p)
				records := 0
				for _, tt := range tests {
					result = tt.err
					p.send("0/b,")
					require.Equal(t, "4/b,"+tt.answer, p.next(), tt.name)
					f.settled(ses)
					f.idle()
					if in == "OnConnect" {
						require.Equal(t, tt.err, receive(t, calls).err, tt.name)
					}
					calls.none(t)
					if tt.omitted != "" {
						records++
					}
					all := f.log.all()
					require.Len(t, all, records, tt.name)
					if tt.omitted != "" {
						require.True(t, strings.HasPrefix(all[records-1], "WARN socketio: unhandled error nsp=/b err=socketio: the data of a ConnectError is left out: "), all[records-1])
						require.True(t, strings.HasSuffix(all[records-1], tt.omitted), all[records-1])
					}
				}
			})
		})
	}

	// The transport refuses a larger message, which would close the session.
	t.Run("MaxPayload", func(t *testing.T) {
		f := start(t, Options{Engine: engineio.Options{MaxPayload: 1024}})
		f.use(f.namespace("/b"), func(context.Context, *Socket, json.RawMessage) error {
			return &ConnectError{"no", []byte(`"` + strings.Repeat("x", 1024) + `"`)}
		})
		p := f.dial(nil)
		p.send("0/b,")
		require.Equal(t, `4/b,{"message":"no"}`, p.next())
		p.alive()
	})

	// A client that got no answer has no data to miss.
	t.Run("no answer", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		n := f.namespace("/")
		h := newHold(t)
		f.onConnect(n, h.run)
		calls := f.onError(n)
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		p.send("1")
		f.endedFor(s, leftFirst)
		h.let(&ConnectError{"no", []byte("{")})
		f.idle()
		require.EqualError(t, receive(t, calls).err, "no")
		require.Empty(t, f.log.all())
	})
}
