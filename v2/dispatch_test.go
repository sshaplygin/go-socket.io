package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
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
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// raw is the OnRaw of a test: it reports the events and handles each with h.
func (f *fixture) raw(n *Namespace, h RawHandler) {
	f.t.Helper()
	require.NoError(f.t, n.OnRaw(h))
}

// blocker is a handler that waits for the test, whatever its context does, and reports the
// name of each event that starts.
func (f *fixture) blocker(n *Namespace) *hold {
	f.t.Helper()
	h := newHold(f.t)
	f.raw(n, func(ctx context.Context, s *Socket, _ RawEvent) error { return h.run(ctx, s) })
	return h
}

// alive requires that the session of p goes on and that the server has handled what p has
// sent before.
func (p *peer) alive() {
	p.t.Helper()
	p.send("0/none,")
	require.Contains(p.t, p.next(), "4/none,", "the session ended, or another packet arrived")
}

// logged waits for n records, because the effect of a failure can be seen before its record,
// and returns all of them.
func (f *fixture) logged(n int) []string {
	f.t.Helper()
	require.Eventually(f.t, func() bool { return len(f.log.all()) >= n }, waitFor, 100*time.Microsecond, "%d records", n)
	return f.log.all()
}

// waitingEvents waits until n events wait for the worker of s.
func (f *fixture) waitingEvents(s *Socket, n int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.queue) == n
	}, waitFor, time.Millisecond)
}

// quiet requires that nothing of the sockets of ses is left behind: no worker, no request.
func (f *fixture) quiet(ses *session, sockets ...*Socket) {
	f.t.Helper()
	for _, s := range sockets {
		s.mu.Lock()   // an end that has cancelled the context counts the worker before it unlocks
		s.mu.Unlock() //nolint:staticcheck // waits for that
	}
	f.idle()
	ses.mu.Lock()
	outlived := ses.outlived
	ses.mu.Unlock()
	require.Zero(f.t, outlived, "ended sockets with a worker")
	for _, s := range sockets {
		s.mu.Lock()
		working, queue, queued, acks := s.working, s.queue, s.queued, len(s.acks)
		s.mu.Unlock()
		require.False(f.t, working, "worker")
		require.Nil(f.t, queue, "queue")
		require.Zero(f.t, queued, "bytes of the queue")
		require.Zero(f.t, acks, "requests")
	}
}

type message struct {
	Text   string
	File   Binary              `json:",omitempty"`
	Nested map[string][]Binary `json:",omitempty"`
}

// counted has an encoding that counts its calls.
type counted struct{ calls *atomic.Int32 }

func (c counted) MarshalJSON() ([]byte, error) {
	c.calls.Add(1)
	return []byte(`"counted"`), nil
}

type unencodable struct{ C chan int }

const (
	internalReply = `[{"code":"internal_error","message":"internal error"}]`
	invalidReply  = `[{"code":"invalid_payload","message":"invalid payload"}]`
	unknownReply  = `[{"code":"unknown_event","message":"unknown event"}]`
)

func TestEventsAndAcks(t *testing.T) {
	// Each event is sent without and with an acknowledgement ID: the handler runs the same
	// way, the failure is logged the same way, and only the second gets an answer.
	t.Run("descriptors", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{MaxEventBytes: 4096})
			n := f.namespace("/")
			ran := make(chan string, 16)
			private := errors.New("private")
			require.NoError(t, NewEvent[string]("event").Handle(n, func(_ context.Context, _ *Socket, v string) error {
				ran <- v
				if v == "fail" {
					return private
				}
				return nil
			}))
			require.NoError(t, NewAckEvent[string, string]("ack").Handle(n, func(_ context.Context, _ *Socket, v string) (string, error) {
				ran <- v
				if v == "fail" {
					return "result", private
				}
				return "<" + v + ">", nil
			}))
			require.NoError(t, NewAckEvent[string, unencodable]("unencodable").Handle(n, func(_ context.Context, _ *Socket, v string) (unencodable, error) {
				ran <- v
				return unencodable{}, nil
			}))
			require.NoError(t, NewAckEvent[string, string]("large").Handle(n, func(_ context.Context, _ *Socket, v string) (string, error) {
				ran <- v
				return strings.Repeat("x", 4090), nil // the result fits alone, its packet does not
			}))
			require.NoError(t, NewAckEvent[Args2[int, Binary], Args2[Binary, int]]("swap").Handle(n,
				func(_ context.Context, _ *Socket, v Args2[int, Binary]) (Args2[Binary, int], error) {
					ran <- string(v.Second)
					return Args2[Binary, int]{v.Second, v.First}, nil
				}))
			require.NoError(t, NewAckEvent[Binary, Binary]("binary").Handle(n, func(_ context.Context, _ *Socket, v Binary) (Binary, error) {
				ran <- string(v)
				return append(Binary("re:"), v...), nil
			}))
			require.NoError(t, NewAckEvent[message, message]("nested").Handle(n, func(_ context.Context, _ *Socket, v message) (message, error) {
				ran <- v.Text + string(v.File) + string(v.Nested["a"][1])
				return v, nil
			}))
			require.NoError(t, NewEvent[struct{}]("none").Handle(n, func(context.Context, *Socket, struct{}) error { ran <- "none"; return nil }))
			require.NoError(t, NewAckEvent[struct{}, struct{}]("none ack").Handle(n, func(context.Context, *Socket, struct{}) (struct{}, error) {
				ran <- "none"
				return struct{}{}, nil
			}))
			require.NoError(t, NewEvent[[]int]("slice").Handle(n, func(_ context.Context, _ *Socket, v []int) error { ran <- fmt.Sprint(v); return nil }))
			require.NoError(t, NewEvent[string]("7").Handle(n, func(_ context.Context, _ *Socket, v string) error { ran <- v; return nil }))

			failed := func(name string) string {
				return "WARN socketio: handler error nsp=/ event=" + name + " err=private"
			}
			unhandled := func(text string) string { return "WARN socketio: unhandled error nsp=/ err=socketio: " + text }
			tests := []struct {
				args        string // of the packet, with the event name
				attachments []string
				ran         string // "" when the handler does not run
				reply       string // with its attachments
				record      string // "" for none
				acked       string // the record with an acknowledgement ID, when it differs
			}{
				{`["event","a"]`, nil, "a", `[null]`, "", ""},
				{`["event","fail"]`, nil, "fail", internalReply, failed("event"), ""},
				{`["event",1]`, nil, "", invalidReply, unhandled(`the payload of the event "event": `), ""},
				{`["event"]`, nil, "", invalidReply, unhandled(`the payload of the event "event": parser: wrong number of arguments`), ""},
				{`["event","a","b"]`, nil, "", invalidReply, unhandled(`the payload of the event "event": parser: wrong number of arguments`), ""},
				{`["ack","a"]`, nil, "a", `[null,"\u003ca\u003e"]`, "", ""},
				{`["ack","fail"]`, nil, "fail", internalReply, failed("ack"), ""},
				{`["ack",{}]`, nil, "", invalidReply, unhandled(`the payload of the event "ack": `), ""},
				{`["unencodable","a"]`, nil, "a", internalReply, "", unhandled(`the result of the event "unencodable": `)},
				{`["large","a"]`, nil, "a", internalReply, "", unhandled(`the result of the event "large": socketio: message too large`)},
				{`["who"]`, nil, "", unknownReply, unhandled(`no handler for the event "who"`), ""},
				{`["swap",1,{"_placeholder":true,"num":0}]`, []string{"b"}, "b", `[null,{"_placeholder":true,"num":0},1]+b`, "", ""},
				{`["swap",1]`, nil, "", invalidReply, unhandled(`the payload of the event "swap": parser: wrong number of arguments`), ""},
				{`["swap",1,2,3]`, nil, "", invalidReply, unhandled(`the payload of the event "swap": parser: wrong number of arguments`), ""},
				{`["swap","x",{"_placeholder":true,"num":0}]`, []string{"b"}, "", invalidReply, unhandled(`the payload of the event "swap": `), ""},
				{`["binary",{"_placeholder":true,"num":0}]`, []string{"b"}, "b", `[null,{"_placeholder":true,"num":0}]+re:b`, "", ""},
				{`["nested",{"Text":"t","File":{"_placeholder":true,"num":0},"Nested":{"a":[{"_placeholder":true,"num":1},{"_placeholder":true,"num":2}]}}]`,
					[]string{"1", "2", "3"}, "t13",
					`[null,{"Text":"t","File":{"_placeholder":true,"num":0},"Nested":{"a":[{"_placeholder":true,"num":1},{"_placeholder":true,"num":2}]}}]+1+2+3`, "", ""},
				{`["none"]`, nil, "none", `[null]`, "", ""},
				{`["none",1,{}]`, nil, "none", `[null]`, "", ""},
				{`["none ack",1]`, nil, "none", `[null]`, "", ""},
				{`["slice",[1,2]]`, nil, "[1 2]", `[null]`, "", ""},
				{`[7,"number"]`, nil, "number", `[null]`, "", ""},
			}
			p := f.dial(tr)
			s := f.connect(p, "/")
			records := 0
			for i, tt := range tests {
				for _, acked := range []bool{false, true} {
					what := fmt.Sprintf("%s acked=%t", tt.args, acked)
					id, record := "", tt.record
					if acked {
						id = fmt.Sprint(i)
						if tt.acked != "" {
							record = tt.acked
						}
					}
					header, answer := "2", "3"+id
					if len(tt.attachments) > 0 {
						header = fmt.Sprintf("5%d-", len(tt.attachments))
					}
					if n := strings.Count(tt.reply, "_placeholder"); n > 0 {
						answer = fmt.Sprintf("6%d-%s", n, id)
					}
					p.send(header+id+tt.args, tt.attachments...)
					if acked {
						require.Equal(t, answer+tt.reply, p.next(), what)
					}
					if tt.ran != "" {
						require.Equal(t, tt.ran, receive(t, ran), what)
					}
					if record != "" {
						records++
						f.logged(records)
					}
					f.idle()
					require.Empty(t, ran, what)
					all := f.log.all()
					require.Len(t, all, records, what)
					if record != "" {
						require.True(t, strings.HasPrefix(all[records-1], record), "%s: %s", what, all[records-1])
					}
				}
			}
			p.alive() // nothing else was sent
			require.Len(t, f.logged(records+1), records+1)
			f.quiet(s.ses, s)
		})
	})

	// A result that nobody asked for is not encoded.
	t.Run("result without an acknowledgement ID", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		var calls atomic.Int32
		require.NoError(t, NewAckEvent[struct{}, counted]("get").Handle(n, func(context.Context, *Socket, struct{}) (counted, error) {
			return counted{&calls}, nil
		}))
		p := f.dial(nil)
		f.connect(p, "/")
		p.send(`2["get"]`)
		p.alive()
		f.idle()
		require.Zero(t, calls.Load())
		p.send(`20["get"]`)
		require.Equal(t, `30[null,"counted"]`, p.next())
		require.EqualValues(t, 1, calls.Load())
	})

	t.Run("OnRaw", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{MaxEventBytes: 256})
			n := f.namespace("/")
			require.NoError(t, NewEvent[string]("typed").Handle(n, func(context.Context, *Socket, string) error { return nil }))
			text := func(s string) parser.Arguments { return parser.Arguments{Values: []json.RawMessage{[]byte(s)}} }
			events, late := make(chan RawEvent, 16), make(chan error, 1)
			fail := errors.New("private")
			f.raw(n, func(ctx context.Context, _ *Socket, e RawEvent) error {
				events <- e
				switch e.Name {
				case "echo":
					return e.Ack.Respond(ctx, e.Args)
				case "empty":
					return e.Ack.Respond(ctx, parser.Arguments{})
				case "twice":
					return errors.Join(e.Ack.Respond(ctx, text("1")), e.Ack.Respond(ctx, text("2")))
				case "fail":
					return fail
				case "answered and failed":
					return errors.Join(e.Ack.Respond(ctx, text("1")), fail)
				case "corrected": // an answer that has no encoding leaves the event unanswered
					ended, cancel := context.WithCancel(ctx)
					cancel()
					for _, err := range []error{
						e.Ack.Respond(ended, text("0")),
						e.Ack.Respond(ctx, text("not JSON")),
						e.Ack.Respond(ctx, text(`"`+strings.Repeat("x", 256)+`"`)),
					} {
						if err == nil {
							return errors.New("no error")
						}
					}
					return e.Ack.Respond(ctx, text(`"third"`))
				case "later":
					go func() { time.Sleep(time.Millisecond); late <- e.Ack.Respond(ctx, text(`"later"`)) }()
				}
				return nil
			})
			p := f.dial(tr)
			s := f.connect(p, "/")
			p.send(`51-["event",1,{"_placeholder":true,"num":0}]`, "file")
			e := receive(t, events)
			require.Nil(t, e.Ack)
			require.Equal(t, RawEvent{Name: "event", Args: parser.Arguments{
				Values:      []json.RawMessage{[]byte("1"), []byte(`{"_placeholder":true,"num":0}`)},
				Attachments: [][]byte{[]byte("file")},
			}}, e)
			for _, tt := range [][2]string{
				{`20["typed","a"]`, `30[null]`},
				{`21["echo",1,"x"]`, `31[1,"x"]`},
				{`22["empty"]`, `32[]`},
				{`23["twice"]`, `33[1]`},
				{`24["fail"]`, `34` + internalReply},
				{`25["answered and failed"]`, `35[1]`},
				{`26["corrected"]`, `36["third"]`},
				{`28["typed",1]`, `38` + invalidReply}, // it has a descriptor, so OnRaw does not get it
				{`27["later"]`, `37["later"]`},
			} {
				p.send(tt[0])
				require.Equal(t, tt[1], p.next(), tt[0])
			}
			p.send(`51-8["echo",{"_placeholder":true,"num":0}]`, "file")
			require.Equal(t, `61-8[{"_placeholder":true,"num":0}]+file`, p.next())
			require.NoError(t, receive(t, late))
			p.send(`29["silent"]`) // OnRaw returned nil and did not answer
			p.alive()
			f.idle()
			lines := f.logged(5)
			require.Contains(t, lines[3], `the payload of the event "typed"`)
			require.Equal(t, []string{
				"WARN socketio: handler error nsp=/ event=twice err=" + errAnswered.Error(),
				"WARN socketio: handler error nsp=/ event=fail err=private",
				"WARN socketio: handler error nsp=/ event=answered and failed err=private",
				"WARN socketio: unhandled error nsp=/none err=Invalid namespace",
			}, slices.Delete(lines, 3, 4))

			// The handler has returned; the end of the socket is the end of the answer.
			for e = range events {
				require.NotEqual(t, "typed", e.Name)
				if e.Name == "silent" {
					break
				}
			}
			require.NoError(t, s.Disconnect())
			require.ErrorIs(t, e.Ack.Respond(bg, text("1")), ErrSocketClosed)
			require.Equal(t, "1", p.next())
		})
	})

	// Of the calls at the same time one answers.
	t.Run("Respond at the same time", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		acks := make(chan RawAck, 1)
		f.raw(n, func(_ context.Context, _ *Socket, e RawEvent) error { acks <- e.Ack; return nil })
		p := f.dial(nil)
		f.connect(p, "/")
		for i := range 50 {
			p.send(fmt.Sprintf(`2%d["x"]`, i))
			ack := receive(t, acks)
			var wins atomic.Int32
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					if ack.Respond(bg, parser.Arguments{}) == nil {
						wins.Add(1)
					}
				})
			}
			wg.Wait()
			require.EqualValues(t, 1, wins.Load())
			require.Equal(t, fmt.Sprintf(`3%d[]`, i), p.next())
			p.alive()
		}
	})

	t.Run("registration", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		event, ack := NewEvent[string]("a"), NewAckEvent[int, int]("a")
		h := func(context.Context, *Socket, string) error { return nil }
		hAck := func(context.Context, *Socket, int) (int, error) { return 0, nil }
		raw := func(context.Context, *Socket, RawEvent) error { return nil }
		require.ErrorIs(t, event.Handle(n, nil), errNilCallback)
		require.ErrorIs(t, ack.Handle(n, nil), errNilCallback)
		require.ErrorIs(t, n.OnRaw(nil), errNilCallback)
		require.NoError(t, event.Handle(n, h))
		require.ErrorIs(t, event.Handle(n, h), errAlreadyRegistered)
		require.ErrorIs(t, ack.Handle(n, hAck), errAlreadyRegistered)
		require.NoError(t, n.OnRaw(raw))
		require.ErrorIs(t, n.OnRaw(raw), errAlreadyRegistered)
		b := f.namespace("/b")
		require.NoError(t, ack.Handle(b, hAck), "each namespace has its own handlers")
		c := f.namespace("/c")
		require.NoError(t, f.srv.Close())
		for name, n := range map[string]*Namespace{"closed": c, "nil": nil, "zero": {}} {
			require.ErrorIs(t, event.Handle(n, h), ErrNamespaceClosed, name)
			require.ErrorIs(t, ack.Handle(n, hAck), ErrNamespaceClosed, name)
			require.ErrorIs(t, n.OnRaw(raw), ErrNamespaceClosed, name)
		}
	})

	// The handler is looked up when the event starts.
	t.Run("registration on a live namespace", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		h := newHold(t)
		require.NoError(t, NewEvent[struct{}]("block").Handle(n, func(ctx context.Context, s *Socket, _ struct{}) error { return h.run(ctx, s) }))
		p := f.dial(nil)
		s := f.connect(p, "/")
		p.send(`2["block"]`)
		h.next()
		p.send(`20["late"]`)
		p.send(`21["raw"]`)
		f.waitingEvents(s, 2)
		require.NoError(t, NewEvent[struct{}]("late").Handle(n, func(context.Context, *Socket, struct{}) error { return nil }))
		f.raw(n, func(ctx context.Context, _ *Socket, e RawEvent) error { return e.Ack.Respond(ctx, parser.Arguments{}) })
		h.let(nil)
		require.Equal(t, `30[null]`, p.next())
		require.Equal(t, `31[]`, p.next())
	})

	// A record names the session, and the name of an event, which the client chooses, is cut.
	t.Run("records", func(t *testing.T) {
		log := &attributes{}
		srv, err := NewServer(Options{Logger: slog.New(log)})
		require.NoError(t, err)
		defer func() { require.NoError(t, srv.Close()) }()
		n, err := srv.Namespace(bg, "/")
		require.NoError(t, err)
		long, cut := strings.Repeat("é", 1000), strings.Repeat("é", loggedName/2)
		require.NoError(t, NewEvent[int](long+"typed").Handle(n, func(context.Context, *Socket, int) error { return errors.New("private") }))
		require.NoError(t, NewAckEvent[struct{}, unencodable](long+"result").Handle(n, func(context.Context, *Socket, struct{}) (unencodable, error) {
			return unencodable{}, nil
		}))
		s := quietSockets(t, srv, 1)[0]
		id := uint64(1)
		for _, tt := range []struct{ args, event, err string }{
			{long + `typed",1`, cut, "private"},
			{long + `typed"`, "", `socketio: the payload of the event "` + cut + `": parser: `},
			{long + `result"`, "", `socketio: the result of the event "` + cut + `": `},
			{long + `unknown"`, "", `socketio: no handler for the event "` + cut + `"`},
		} {
			p := event(`["` + tt.args + `]`)
			p.ID = &id
			s.receive(p)
			<-srv.userCode.returned()
			require.Equal(t, s.ses.conn.ID(), log.last["sid"])
			require.Equal(t, "/", log.last["nsp"])
			require.Equal(t, tt.event, log.last["event"])
			require.True(t, strings.HasPrefix(log.last["err"], tt.err), log.last["err"])
			require.Less(t, len(log.last["err"]), 2*loggedName)
		}
	})

	// Decoding, encoding and the text of an error are code of the application: they can use
	// the socket, and the reader goes on.
	t.Run("application code under no lock", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		var s *Socket
		use := func() {
			_ = s.Join("used")
			_ = s.Leave("used")
			_, _ = n.LocalSockets().Snapshot(s.ID())
			n.handler("x")
		}
		require.NoError(t, NewAckEvent[user, user]("get").Handle(n, func(_ context.Context, _ *Socket, v user) (user, error) { return v, nil }))
		require.NoError(t, NewEvent[int]("fail").Handle(n, func(context.Context, *Socket, int) error {
			return textError(func() string { use(); return "used" })
		}))
		p := f.dial(nil)
		s = f.connect(p, "/")
		userHook.Store(&use)
		defer userHook.Store(nil)
		p.send(`20["get",{}]`)
		require.Equal(t, `30[null,"user"]`, p.next())
		p.send(`21["fail",1]`)
		require.Equal(t, `31`+internalReply, p.next())
		require.NoError(t, NewEvent[user]("u").Emit(bg, s, user{}))
		require.Equal(t, `2["u","user"]`, p.next())
		_, err := NewEvent[user]("u").EmitTo(bg, n.To(), user{})
		require.NoError(t, err)
		require.Equal(t, `2["u","user"]`, p.next())
		f.idle()
		require.Equal(t, []string{"WARN socketio: handler error nsp=/ event=fail err=used"}, f.log.all())
	})

	// The runtime sends no reserved name, and none arrives.
	t.Run("reserved names", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		require.ErrorIs(t, NewEvent[int]("disconnect").Emit(bg, s, 1), parser.ErrInvalid)
		p.alive()
		p.send(`2["disconnect"]`)
		require.Equal(t, "closed", p.next())
	})
}

// attributes keeps the attributes of the last record.
type attributes struct {
	slog.Handler
	last map[string]string
}

func (*attributes) Enabled(context.Context, slog.Level) bool { return true }

func (a *attributes) Handle(_ context.Context, rec slog.Record) error {
	a.last = map[string]string{}
	rec.Attrs(func(attr slog.Attr) bool { a.last[attr.Key] = attr.Value.String(); return true })
	return nil
}

// userHook is what the encoding and the decoding of user call.
var userHook atomic.Pointer[func()]

type user struct{}

func (user) MarshalJSON() ([]byte, error)  { (*userHook.Load())(); return []byte(`"user"`), nil }
func (*user) UnmarshalJSON(_ []byte) error { (*userHook.Load())(); return nil }

func TestOrdering(t *testing.T) {
	t.Run("one socket", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			const events = 1000
			f := start(t, Options{HandlerQueueEvents: events})
			n := f.namespace("/")
			var running atomic.Int32
			got := make(chan int, events)
			require.NoError(t, NewAckEvent[int, int]("n").Handle(n, func(_ context.Context, _ *Socket, i int) (int, error) {
				if running.Add(1) != 1 {
					return 0, errors.New("two handlers of one socket run at the same time")
				}
				defer running.Add(-1)
				got <- i
				return i, nil
			}))
			p := f.dial(tr)
			s := f.connect(p, "/")
			for i := range events {
				p.send(fmt.Sprintf(`2%d["n",%d]`, i, i))
			}
			for i := range events {
				require.Equal(t, fmt.Sprintf(`3%d[null,%d]`, i, i), p.next())
				require.Equal(t, i, receive(t, got))
			}
			// The worker ends and starts again between these.
			for i := range 200 {
				p.send(fmt.Sprintf(`2%d["n",%d]`, i, i))
				require.Equal(t, fmt.Sprintf(`3%d[null,%d]`, i, i), p.next())
			}
			require.Empty(t, f.log.all())
			f.quiet(s.ses, s)
		})
	})

	// An event that arrives while the worker decides to rest finds it running or starts
	// another.
	t.Run("event at the end of the worker", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		var handled atomic.Int32
		f.raw(n, func(context.Context, *Socket, RawEvent) error { handled.Add(1); return nil })
		s := f.connect(f.dial(nil), "/")
		packet := event(`["x"]`)
		for i := range 2000 {
			before := handled.Load()
			s.receive(packet)
			if i%2 == 0 {
				runtime.Gosched()
			}
			s.receive(packet)
			require.Eventually(t, func() bool { return handled.Load() == before+2 }, waitFor, time.Microsecond)
		}
		f.quiet(s.ses, s)
	})

	t.Run("other sockets", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		h := newHold(t)
		require.NoError(t, NewEvent[struct{}]("block").Handle(n, func(ctx context.Context, s *Socket, _ struct{}) error { return h.run(ctx, s) }))
		echo := func(ctx context.Context, _ *Socket, e RawEvent) error { return e.Ack.Respond(ctx, e.Args) }
		f.raw(n, echo)
		f.raw(f.namespace("/b"), echo)
		p, other := f.dial(nil), f.dial(nil)
		f.connect(p, "/")
		f.connect(p, "/b")
		f.connect(other, "/")
		p.send(`2["block"]`)
		h.next()
		p.send(`20["echo"]`)
		p.send(`2/b,1["echo"]`)
		require.Equal(t, `3/b,1[]`, p.next(), "another namespace of the session")
		other.send(`20["echo"]`)
		require.Equal(t, `30[]`, other.next(), "another session")
		h.let(nil)
		require.Equal(t, `30[]`, p.next())
	})

	// Nothing that waits starts after the end, whatever ends the socket.
	t.Run("after the end", func(t *testing.T) {
		ends := map[string]func(f *fixture, p *peer, s *Socket){
			"Disconnect":     func(_ *fixture, _ *peer, s *Socket) { require.NoError(t, s.Disconnect()) },
			"DISCONNECT":     func(_ *fixture, p *peer, _ *Socket) { p.send("1") },
			"lost transport": func(_ *fixture, p *peer, _ *Socket) { _ = p.conn.Close() },
			"Close":          func(f *fixture, _ *peer, _ *Socket) { require.NoError(t, f.srv.Close()) },
			"Shutdown": func(f *fixture, _ *peer, _ *Socket) {
				ctx, cancel := context.WithCancel(bg)
				cancel()
				require.ErrorIs(t, f.srv.Shutdown(ctx), context.Canceled, "it waits for the handler")
			},
		}
		for name, end := range ends {
			t.Run(name, func(t *testing.T) {
				overTransports(t, func(t *testing.T, tr transport.Transport) {
					f := start(t, Options{})
					n := f.namespace("/")
					h := newHold(t)
					// Its answer comes after the end too, and is not sent.
					require.NoError(t, NewAckEvent[struct{}, struct{}]("x").Handle(n, func(ctx context.Context, s *Socket, _ struct{}) (struct{}, error) {
						return struct{}{}, h.run(ctx, s)
					}))
					left := f.onDisconnect(n)
					p := f.dial(tr)
					s := f.connect(p, "/")
					for i := range 5 {
						p.send(fmt.Sprintf(`2%d["x"]`, i))
					}
					h.next()
					f.waitingEvents(s, 4)
					end(f, p, s)
					receive(t, s.Context().Done())
					left.none(t) // it waits for the handler
					h.open()
					receive(t, left)
					f.idle()
					require.Empty(t, h.entered, "an event started after the end")
					if name == "Disconnect" {
						require.Equal(t, "1", p.next())
					}
					if s.ses.endReason() == "" {
						p.alive() // no acknowledgement came first
					} else {
						require.Equal(t, "closed", p.next(), "an acknowledgement after the end")
					}
					f.quiet(s.ses, s)
				})
			})
		}
	})

	// The events race with Disconnect: after it has returned only the first line of a handler can
	// follow whose start was decided before.
	t.Run("events and Disconnect", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		var ended atomic.Bool
		var after atomic.Int32
		f.raw(n, func(context.Context, *Socket, RawEvent) error {
			if ended.Load() {
				after.Add(1)
			}
			runtime.Gosched() // so that events wait
			return nil
		})
		p := f.dial(nil)
		var s *Socket
		for range 200 {
			s = f.connect(p, "/")
			var wg sync.WaitGroup
			some := make(chan struct{})
			wg.Go(func() {
				for i := range 40 {
					s.receive(event(`["x"]`))
					if i == 10 {
						close(some)
					}
				}
			})
			<-some
			require.NoError(t, s.Disconnect())
			ended.Store(true)
			wg.Wait()
			f.idle()
			require.LessOrEqual(t, after.Swap(0), int32(1))
			ended.Store(false)
			require.Equal(t, "1", p.next())
		}
		f.quiet(s.ses, s)
	})
}

func TestHandlerQueue(t *testing.T) {
	// overflow requires the end of the session of s and of other because of the queue.
	overflow := func(t *testing.T, f *fixture, p *peer, s, other *Socket, left, otherLeft ends) {
		t.Helper()
		require.Equal(t, "closed", p.next(), "no DISCONNECT")
		f.endedFor(s, "handler queue full")
		f.endedFor(other, "handler queue full")
		require.Equal(t, "/b handler queue full", receive(t, otherLeft))
		left.none(t) // its handler runs
		require.Equal(t, "forced close", s.ses.conn.CloseReason())
		require.Equal(t, []string{"WARN socketio: unhandled error nsp=/ err=" + errHandlerQueueFull.Error()}, f.logged(1))
	}
	run := func(name string, opts Options, fill func(p *peer), waiting int, last func(p *peer)) {
		t.Run(name, func(t *testing.T) {
			overTransports(t, func(t *testing.T, tr transport.Transport) {
				f := start(t, opts)
				n, b := f.namespace("/"), f.namespace("/b")
				h := f.blocker(n)
				left, otherLeft := f.onDisconnect(n), f.onDisconnect(b)
				p := f.dial(tr)
				s, other := f.connect(p, "/"), f.connect(p, "/b")
				for range 2 { // what has started counts no longer
					p.send(`2["runs"]`)
					h.next()
					fill(p)
					f.waitingEvents(s, waiting)
					require.True(t, s.Connected())
					for range waiting {
						h.let(nil)
						h.next()
					}
					h.let(nil)
					f.idle()
				}
				p.send(`2["runs"]`)
				h.next()
				fill(p)
				f.waitingEvents(s, waiting)
				last(p)
				overflow(t, f, p, s, other, left, otherLeft)
				h.open()
				require.Equal(t, "/ handler queue full", receive(t, left))
				require.Empty(t, h.entered)
				f.quiet(s.ses, s, other)
			})
		})
	}
	fill := func(p *peer) {
		for range 3 {
			p.send(`2["w"]`)
		}
	}
	run("events", Options{HandlerQueueEvents: 3}, fill, 3, func(p *peer) { p.send(`2["over"]`) })
	// The payload and the attachments count: 5, 5 and 35 + 2 bytes. 4 are free then.
	run("bytes", Options{HandlerQueueBytes: 51}, func(p *peer) {
		p.send(`2["w"]`)
		p.send(`2["w"]`)
		p.send(`51-["w",{"_placeholder":true,"num":0}]`, "12")
	}, 3, func(p *peer) { p.send(`2["w"]`) })

	t.Run("event larger than the queue", func(t *testing.T) {
		f := start(t, Options{HandlerQueueBytes: 16})
		n := f.namespace("/")
		started := make(chan struct{}, 2)
		f.raw(n, func(context.Context, *Socket, RawEvent) error { started <- struct{}{}; return nil })
		p := f.dial(nil)
		s := f.connect(p, "/")
		p.send(`2["` + strings.Repeat("x", 12) + `"]`) // 16 bytes fit
		receive(t, started)
		p.send(`2["` + strings.Repeat("x", 13) + `"]`)
		require.Equal(t, "closed", p.next())
		f.endedFor(s, "handler queue full")
		f.idle()
		require.Empty(t, started)
	})

	// The sockets of a session do not share a queue: each can fill its own.
	for name, opts := range map[string]Options{
		"events of each socket": {HandlerQueueEvents: 3},
		"bytes of each socket":  {HandlerQueueBytes: 15},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, opts)
			p := f.dial(nil)
			for _, name := range []string{"/", "/b", "/c"} {
				h := f.blocker(f.namespace(name))
				s := f.connect(p, name)
				prefix := "2"
				if name != "/" {
					prefix += name + ","
				}
				p.send(prefix + `["runs"]`)
				h.next()
				for range 3 {
					p.send(prefix + `["w"]`)
				}
				f.waitingEvents(s, 3)
			}
			p.alive()
		})
	}

	// The overflow closes the session and does not drain it: what the server has queued for
	// the client is discarded.
	t.Run("messages for the client", func(t *testing.T) {
		f := start(t, Options{HandlerQueueEvents: 1})
		h := f.blocker(f.namespace("/"))
		p, s := f.connectPoller()
		require.NoError(t, s.SendPacket(bg, event(`["never read"]`)))
		require.Equal(t, http.StatusOK, p.post(`42["runs"]`))
		h.next()
		p.post(`42["waits"]`, `42["over"]`)
		f.endedFor(s, "handler queue full")
		require.Eventually(t, func() bool { return f.srv.engine.Count() == 0 }, waitFor, time.Millisecond)
		status, _ := p.get()
		require.Equal(t, http.StatusBadRequest, status)
	})

	// While a typed handler runs, the server holds neither the packet nor its split arguments,
	// which take many times its bytes.
	t.Run("running event", func(t *testing.T) {
		srv, n := quietServer(t, Options{})
		started := make(chan struct{})
		event := runningEvents[0]
		require.NoError(t, event.register(n, started))
		s := quietSockets(t, srv, 1)[0]
		require.Less(t, startEvent(t, s, event.data, started), int64(len(event.data)/4))
	})

	// A client that sends as many events as the queue holds does not depend on when the
	// worker starts.
	t.Run("full burst", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		var calls atomic.Int32
		f.raw(n, func(context.Context, *Socket, RawEvent) error { calls.Add(1); return nil })
		p, s := f.connectPoller()
		burst := make([]string, 1024)
		for i := range burst {
			burst[i] = `42["x"]`
		}
		for i := range 5 {
			require.Equal(t, http.StatusOK, p.post(burst...))
			require.Eventually(t, func() bool { return calls.Load() == int32(len(burst)*(i+1)) }, waitFor, 100*time.Microsecond)
			f.idle()
		}
		require.True(t, s.Connected())
	})

	// A client that emits 1000 events in a row keeps its connection with the default options.
	// The first handler waits for all of them, so the speed of the handlers does not matter.
	t.Run("burst with acknowledgements", func(t *testing.T) {
		const events = 1000
		serve := func(t *testing.T) (f *fixture, release func()) {
			f, arrived := start(t, Options{}), make(chan struct{})
			release = sync.OnceFunc(func() { close(arrived) })
			t.Cleanup(release)
			f.raw(f.namespace("/"), func(ctx context.Context, _ *Socket, e RawEvent) error {
				<-arrived
				return e.Ack.Respond(ctx, e.Args)
			})
			return f, release
		}
		sent := make([]string, events)
		want := make([]string, events)
		for i := range events {
			sent[i], want[i] = fmt.Sprintf(`2%d["x",%d]`, i, i), fmt.Sprintf(`3%d[%d]`, i, i)
		}
		t.Run("websocket", func(t *testing.T) {
			f, release := serve(t)
			p := f.dial(nil)
			s := f.connect(p, "/")
			for _, text := range sent {
				p.send(text)
			}
			f.waitingEvents(s, events-1)
			release()
			for i := range events {
				require.Equal(t, want[i], p.next())
			}
			p.alive()
		})
		t.Run("one polling request", func(t *testing.T) {
			f, release := serve(t)
			p, s := f.connectPoller()
			body := make([]string, events)
			for i := range body {
				body[i] = "4" + sent[i]
			}
			require.Equal(t, http.StatusOK, p.post(body...))
			f.waitingEvents(s, events-1)
			release()
			var got []string
			for len(got) < events {
				got = append(got, p.poll()...)
			}
			for i := range got {
				require.Equal(t, "4"+want[i], got[i])
			}
			require.True(t, s.Connected())
		})
	})

	// The heartbeat, the acknowledgements and the packets of other namespaces are handled
	// while a handler blocks. TestHeartbeatWhileBlocked says why PINGs are counted.
	t.Run("heartbeat", func(t *testing.T) {
		f := start(t, Options{Engine: engineio.Options{PingInterval: 10 * time.Millisecond, PingTimeout: time.Hour}})
		h := f.blocker(f.namespace("/"))
		p := f.poller()
		f.waitStack("(*Session).ping(") // the PING waits for a poll and precedes the CONNECT ack
		s := f.join(p)
		p.post(`42["x"]`, `42["x"]`)
		h.next()
		for range 5 {
			require.Equal(t, []string{"2"}, p.raw())
			require.Equal(t, http.StatusOK, p.post("3"))
		}
		f.waitingEvents(s, 1)
	})

	// The queue exists only while events wait.
	t.Run("idle", func(t *testing.T) {
		f := start(t, Options{})
		h := f.blocker(f.namespace("/"))
		p := f.dial(nil)
		s := f.connect(p, "/")
		f.quiet(s.ses, s)
		p.send(`2["x"]`)
		h.next()
		p.send(`2["x"]`)
		f.waitingEvents(s, 1)
		h.let(nil)
		h.next()
		h.let(nil)
		f.quiet(s.ses, s)
		for _, stack := range moduleGoroutines() {
			require.NotContains(t, stack, "(*Socket)", "a goroutine of an idle socket")
		}
	})
}

// TestEndedWorkers: at most 64 sockets of a session that have ended run code of the
// application.
func TestEndedWorkers(t *testing.T) {
	const bound = 64
	type round func(f *fixture, p *peer, h *hold)
	clientLeaves := func(f *fixture, p *peer, h *hold) {
		f.connect(p, "/")
		p.send(`2["x"]`)
		h.next()
		p.send("1")
	}
	serverLeaves := func(f *fixture, p *peer, h *hold) {
		s := f.connect(p, "/")
		p.send(`2["x"]`)
		h.next()
		go func() { _ = s.Disconnect() }()
	}
	tests := map[string]struct {
		round      round
		disconnect bool // OnDisconnect blocks, not the handler
		farewell   bool // the client gets a DISCONNECT each time
		reason     string
	}{
		"handler":           {clientLeaves, false, false, leftFirst},
		"handler, server":   {serverLeaves, false, true, reasonServerDisconnect},
		"OnDisconnect":      {func(f *fixture, p *peer, h *hold) { f.connect(p, "/"); p.send("1"); h.next() }, true, false, leftFirst},
		"left in OnConnect": {func(_ *fixture, p *peer, h *hold) { p.send("0/leaves,"); p.next(); h.next() }, true, true, reasonServerDisconnect},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			overTransports(t, func(t *testing.T, tr transport.Transport) {
				f := start(t, Options{})
				n, leaves, other := f.namespace("/"), f.namespace("/leaves"), f.namespace("/other")
				f.onConnect(leaves, func(_ context.Context, s *Socket) error { return s.Disconnect() })
				h, left := newHold(t), make(ends, 256)
				for _, n := range []*Namespace{n, leaves} {
					require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, reason string) {
						if tt.disconnect {
							_ = h.run(ctx, s)
						}
						left.run(ctx, s, reason)
					}))
				}
				f.raw(n, func(ctx context.Context, s *Socket, _ RawEvent) error { return h.run(ctx, s) })
				otherLeft := f.onDisconnect(other)
				p := f.dial(tr)
				ses := f.connect(p, "/other").ses
				outlived := func(n int) {
					t.Helper()
					require.Eventually(t, func() bool {
						ses.mu.Lock()
						defer ses.mu.Unlock()
						return ses.outlived == n
					}, waitFor, time.Millisecond)
				}
				one := func(i int) {
					t.Helper()
					tt.round(f, p, h)
					outlived(i)
					if tt.farewell {
						require.True(t, strings.HasPrefix(p.next(), "1"))
					}
				}
				for i := range bound {
					one(i + 1)
				}
				// Those that have returned count no longer.
				for i := range 3 {
					h.let(nil)
					outlived(bound - 1 - i)
				}
				for i := range 3 {
					one(bound - 2 + i)
				}
				p.alive()
				otherLeft.none(t)
				tt.round(f, p, h)
				require.Equal(t, "/other handler queue full", receive(t, otherLeft))
				for got := p.next(); got != "closed"; got = p.next() {
					require.True(t, tt.farewell && strings.HasPrefix(got, "1"), got)
				}
				require.Equal(t, "forced close", ses.conn.CloseReason())
				h.open()
				f.idle()
				require.Len(t, left, bound+4)
				for range bound + 4 { // the last one had ended before the session
					require.Contains(t, receive(t, left), " "+tt.reason)
				}
				require.Equal(t, []string{
					"WARN socketio: unhandled error nsp=/none err=Invalid namespace",
					"WARN socketio: unhandled error nsp=" + map[bool]string{true: "/leaves", false: "/"}[name == "left in OnConnect"] + " err=" + errEndedSockets.Error(),
				}, f.logged(2))
				outlived(0)
				f.quiet(ses)
			})
		})
	}

	// Each session has its own count: a client does not close the session of another.
	t.Run("sessions", func(t *testing.T) {
		f := start(t, Options{})
		h := f.blocker(f.namespace("/"))
		peers := []*peer{f.dial(nil), f.dial(nil)}
		for range bound {
			for _, p := range peers {
				clientLeaves(f, p, h)
			}
		}
		for _, p := range peers {
			p.alive() // the reader has handled the last DISCONNECT, which would close the session
		}
	})

	// The end of more connected sockets than that does not cut a drain short.
	t.Run("drain", func(t *testing.T) {
		f := start(t, Options{})
		h := newHold(t)
		left := make(ends, 256)
		p := f.poller()
		var s *Socket
		for i := range bound + 2 {
			n := f.namespace(fmt.Sprintf("/%d", i))
			f.raw(n, func(ctx context.Context, s *Socket, _ RawEvent) error { return h.run(ctx, s) })
			require.NoError(t, n.OnDisconnect(left.run))
			require.Equal(t, http.StatusOK, p.post("40"+n.name+","))
			ackedID(t, "40"+n.name+",", p.poll()[0])
			require.Equal(t, http.StatusOK, p.post("42"+n.name+`,["x"]`))
			s = h.next()
		}
		f.queued(s.ses, 0)
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		done := make(chan error, 1)
		go func() { done <- f.srv.Shutdown(bg) }()
		receive(t, s.Context().Done())
		require.Eventually(t, func() bool {
			s.ses.mu.Lock()
			defer s.ses.mu.Unlock()
			return s.ses.outlived == bound+2
		}, waitFor, time.Millisecond)
		require.Equal(t, []string{"42" + s.nsp.name + `,["last"]`}, p.poll())
		h.open()
		require.NoError(t, receive(t, done), "it waits for the handlers")
		require.Len(t, left, bound+2)
		for range bound + 2 {
			require.Contains(t, receive(t, left), " server shutting down")
		}
		require.Empty(t, f.log.all())
	})

	// Only the sockets with a running worker count.
	t.Run("returned", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		f.raw(n, func(context.Context, *Socket, RawEvent) error { return nil })
		p := f.dial(nil)
		var s *Socket
		for range 2 * bound {
			s = f.connect(p, "/")
			p.send(`2["x"]`)
			p.send("1")
			receive(t, s.Context().Done())
			f.idle()
		}
		p.alive()
		f.quiet(s.ses, s)
	})
}

func TestHandlerContext(t *testing.T) {
	value := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), contextKey{}, "value")))
		})
	}
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{}, value)
		n := f.namespace("/")
		contexts := make(chan context.Context, 2)
		require.NoError(t, NewEvent[struct{}]("typed").Handle(n, func(ctx context.Context, _ *Socket, _ struct{}) error {
			contexts <- ctx
			return nil
		}))
		f.raw(n, func(ctx context.Context, _ *Socket, _ RawEvent) error { contexts <- ctx; return nil })
		p := f.dial(tr)
		s := f.connect(p, "/")
		p.send(`2["typed"]`)
		p.send(`2["raw"]`)
		typed, raw := receive(t, contexts), receive(t, contexts)
		f.idle()
		for _, ctx := range []context.Context{typed, raw} {
			require.NoError(t, ctx.Err(), "the handler has returned")
			require.Equal(t, "value", ctx.Value(contextKey{}))
			_, bounded := ctx.Deadline()
			require.False(t, bounded)
		}
		require.NoError(t, s.Disconnect())
		require.ErrorIs(t, typed.Err(), context.Canceled)
		require.ErrorIs(t, raw.Err(), context.Canceled)
	})

	// A handler can end its socket and its server. OnDisconnect follows it.
	t.Run("ends", func(t *testing.T) {
		calls := map[string]func(f *fixture, s *Socket) error{
			"Disconnect":   func(_ *fixture, s *Socket) error { return s.Disconnect() },
			"Socket.Close": func(_ *fixture, s *Socket) error { return s.Close() },
			"Close":        func(f *fixture, _ *Socket) error { return f.srv.Close() },
			"Shutdown": func(f *fixture, _ *Socket) error {
				ctx, cancel := context.WithTimeout(bg, 20*time.Millisecond)
				defer cancel()
				if err := f.srv.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
					return fmt.Errorf("Shutdown: %w", err)
				}
				return nil
			},
		}
		for name, call := range calls {
			t.Run(name, func(t *testing.T) {
				f := start(t, Options{})
				n := f.namespace("/")
				left := f.onDisconnect(n)
				result := make(chan error, 1)
				f.raw(n, func(ctx context.Context, s *Socket, _ RawEvent) error {
					err := call(f, s)
					switch {
					case ctx.Err() == nil || s.Connected():
						err = errors.Join(err, errors.New("connected after the end"))
					case len(left) > 0:
						err = errors.New("OnDisconnect ran during the handler")
					}
					result <- err
					return nil
				})
				p := f.dial(nil)
				f.connect(p, "/")
				p.send(`20["x"]`)
				require.NoError(t, receive(t, result))
				receive(t, left)
				f.idle()
				left.none(t)
			})
		}
	})

	t.Run("Shutdown waits", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		h := f.blocker(n)
		p := f.dial(nil)
		s := f.connect(p, "/")
		p.send(`2["x"]`)
		h.next()
		done := make(chan error, 1)
		go func() { done <- f.srv.Shutdown(bg) }()
		receive(t, s.Context().Done())
		f.waited()
		select {
		case err := <-done:
			t.Fatalf("Shutdown returned %v while a handler runs", err)
		default:
		}
		h.open()
		require.NoError(t, receive(t, done))
	})
}

// TestDiscardedEventMemory: an ended socket whose handler runs on keeps nothing of the events that
// waited but what the hooks get, whatever the client has made large.
func TestDiscardedEventMemory(t *testing.T) {
	const ended, waiting, size = 4, 7, 128 << 10
	large := strings.Repeat("x", size-64)
	for name, text := range map[string]string{
		"name": `2["` + large + `"]`, "escaped name": `2["\u0061` + large + `"]`, "argument": `2["a","` + large + `"]`,
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, Options{})
			h := f.blocker(f.namespace("/"))
			p := f.dial(nil)
			before := heapInUse()
			for range ended {
				s := f.connect(p, "/")
				p.send(`2["runs"]`)
				h.next()
				for range waiting {
					p.send(text)
				}
				f.waitingEvents(s, waiting)
				p.send("1")
				receive(t, s.Context().Done())
			}
			// 3.5 MiB have waited.
			require.Eventually(t, func() bool { return heapInUse()-before < ended*waiting*size/2 }, waitFor, 10*time.Millisecond)
			h.open()
			f.idle()
		})
	}
}

// TestHandlerExit: code of the application that ends its goroutine with runtime.Goexit, as
// testing.T.FailNow does, has failed. The worker of the socket goes on.
func TestHandlerExit(t *testing.T) {
	f := start(t, Options{})
	n := f.namespace("/")
	require.NoError(t, NewEvent[struct{}]("exit").Handle(n, func(context.Context, *Socket, struct{}) error {
		runtime.Goexit()
		return nil
	}))
	f.raw(n, func(ctx context.Context, _ *Socket, e RawEvent) error {
		if err := e.Ack.Respond(ctx, e.Args); err != nil {
			return err
		}
		if e.Name == "answer and exit" {
			runtime.Goexit()
		}
		return nil
	})
	var left atomic.Int32
	require.NoError(t, n.OnDisconnect(func(context.Context, *Socket, string) { left.Add(1); runtime.Goexit() }))
	p := f.dial(nil)
	s := f.connect(p, "/")
	p.send(`20["exit"]`)
	p.send(`21["answer and exit"]`)
	p.send(`22["next"]`)
	require.Equal(t, `30`+internalReply, p.next())
	require.Equal(t, `31[]`, p.next())
	require.Equal(t, `32[]`, p.next())
	f.quiet(s.ses, s)
	require.Equal(t, []string{
		"WARN socketio: handler error nsp=/ event=exit err=" + errCallbackExited.Error(),
		"WARN socketio: handler error nsp=/ event=answer and exit err=" + errCallbackExited.Error(),
	}, f.log.all())
	p.send("1")
	receive(t, s.Context().Done())
	f.quiet(s.ses, s)
	require.EqualValues(t, 1, left.Load())
	require.NoError(t, f.srv.Shutdown(bg), "no worker is missing")

	for _, exit := range []string{"Error", "log socketio: handler error", "log socketio: unhandled error"} {
		t.Run(exit, func(t *testing.T) { exitInReport(t, exit) })
	}

	// The answer to a failure does not fit in the queue and ends the session, whose record the
	// log handler gets on the worker.
	t.Run("log engineio: session close", func(t *testing.T) {
		f := start(t, Options{OutboundQueueGroups: 1})
		n := f.namespace("/")
		require.NoError(t, NewEvent[struct{}]("fail").Handle(n, func(context.Context, *Socket, struct{}) error { return errors.New("private") }))
		left := f.onDisconnect(n)
		p, s := f.connectPoller()
		require.NoError(t, s.SendPacket(bg, event(`["fills the queue"]`)))
		f.log.watch("engineio: session close", runtime.Goexit)
		p.post(`420["fail"]`)
		require.Equal(t, "/ write buffer full", receive(t, left))
		f.quiet(s.ses, s)
		receive(t, s.ses.done)
		require.NoError(t, f.srv.Shutdown(bg))
	})

	// The reader or the writer of the session runs the code: nobody else can read or write, so the
	// session ends with its sockets.
	onSession := func(name string, provoke func(f *fixture, p *peer, s *Socket, armed *atomic.Bool)) {
		t.Run(name, func(t *testing.T) {
			var armed atomic.Bool
			f := start(t, Options{Engine: engineio.Options{Hooks: &engineio.Hooks{
				PacketWrite: func(context.Context, engineio.SessionInfo, engineio.PacketInfo) {
					if armed.Load() {
						runtime.Goexit()
					}
				},
			}}})
			left := f.onDisconnect(f.namespace("/"))
			p := f.dial(nil)
			s := f.connect(p, "/")
			f.queued(s.ses, 0)
			provoke(f, p, s, &armed)
			require.Equal(t, "/ transport error", receive(t, left))
			f.quiet(s.ses, s)
			receive(t, s.ses.done)
			require.Zero(t, f.srv.Count())
			require.Equal(t, []string{"WARN socketio: unhandled error err=" + errSessionExited.Error()}, slices.DeleteFunc(f.logged(1), func(line string) bool {
				return strings.Contains(line, "packet dropped")
			}))
		})
	}
	onSession("log handler on the reader", func(f *fixture, p *peer, _ *Socket, _ *atomic.Bool) {
		f.log.watch("socketio: packet dropped", runtime.Goexit)
		p.send("31[]")
	})
	onSession("hook on the writer", func(_ *fixture, _ *peer, s *Socket, armed *atomic.Bool) {
		armed.Store(true)
		require.NoError(t, s.SendPacket(bg, event(`["x"]`)))
	})
}

// exitInReport ends the goroutine in the report of a failure, which calls the Error method and
// the log handler of the application. The event is answered and reported once, and the worker
// goes on.
func exitInReport(t *testing.T, exit string) {
	const (
		exited  = "WARN socketio: handler error nsp=/ event=exit err=the callback ended its goroutine"
		unknown = `WARN socketio: unhandled error nsp=/ err=socketio: no handler for the event "unknown"`
	)
	f := start(t, Options{})
	n := f.namespace("/")
	require.NoError(t, NewEvent[struct{}]("fail").Handle(n, func(context.Context, *Socket, struct{}) error {
		if exit == "Error" {
			return textError(func() string { runtime.Goexit(); return "" })
		}
		return errors.New("private")
	}))
	require.NoError(t, NewEvent[struct{}]("exit").Handle(n, func(context.Context, *Socket, struct{}) error {
		runtime.Goexit()
		return nil
	}))
	require.NoError(t, NewEvent[struct{}]("next").Handle(n, func(context.Context, *Socket, struct{}) error { return nil }))
	left := f.onDisconnect(n)
	p := f.dial(nil)
	s := f.connect(p, "/")
	if message, ok := strings.CutPrefix(exit, "log "); ok {
		f.log.watch(message, runtime.Goexit) // the record is not kept
	}
	p.send(`20["fail"]`)
	p.send(`21["exit"]`)
	p.send(`22["unknown"]`)
	p.send(`23["next"]`)
	require.Equal(t, `30`+internalReply, p.next())
	require.Equal(t, `31`+internalReply, p.next())
	require.Equal(t, `32`+unknownReply, p.next())
	require.Equal(t, `33[null]`, p.next())
	f.quiet(s.ses, s)
	require.Equal(t, map[string][]string{
		"Error":                         {exited, unknown},
		"log socketio: handler error":   {unknown},
		"log socketio: unhandled error": {"WARN socketio: handler error nsp=/ event=fail err=private", exited},
	}[exit], f.log.all(), "each failure is reported once")
	p.send("1")
	require.Equal(t, "/ "+leftFirst, receive(t, left))
	f.quiet(s.ses, s)
	left.none(t)
	require.NoError(t, f.srv.Shutdown(bg), "no worker is missing")
}

// handlerPanic selects what the process that TestHandlerPanic starts does.
const handlerPanic = "SOCKETIO_TEST_HANDLER_PANIC"

// TestHandlerPanic: a panic of a handler, of OnError or of OnDisconnect ends the process with that
// panic, and nothing is sent for it. Each case runs in a process of its own.
func TestHandlerPanic(t *testing.T) {
	if in := os.Getenv(handlerPanic); in != "" {
		f := start(t, Options{})
		n := f.namespace("/")
		fail := func(place string) {
			if place == in {
				panic("failed in " + place)
			}
		}
		require.NoError(t, NewEvent[struct{}]("a").Handle(n, func(context.Context, *Socket, struct{}) error { fail("handler"); return nil }))
		f.raw(n, func(context.Context, *Socket, RawEvent) error { fail("OnRaw"); return nil })
		require.NoError(t, n.OnError(func(context.Context, *Socket, error) { fail("OnError") }))
		require.NoError(t, NewEvent[int]("c").Handle(n, func(context.Context, *Socket, int) error { return nil }))
		require.NoError(t, n.OnDisconnect(func(context.Context, *Socket, string) { fail("OnDisconnect") }))
		p := f.dial(nil)
		f.connect(p, "/")
		switch in {
		case "handler":
			p.send(`20["a"]`)
		case "OnRaw":
			p.send(`20["b"]`)
		case "OnError":
			p.send(`2["c","no number"]`)
		default:
			p.send("1")
		}
		if got := p.next(); got != "closed" {
			fmt.Println("the client got", got)
		}
		select {} // the parent stops a process that does not end
	}
	for _, in := range []string{"handler", "OnRaw", "OnError", "OnDisconnect"} {
		t.Run(in, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(bg, time.Minute) // only a hang reaches it
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHandlerPanic$")
			cmd.Env = append(os.Environ(), handlerPanic+"="+in)
			out, err := cmd.CombinedOutput()
			require.NoError(t, ctx.Err(), "the process went on: %s", out)
			require.Error(t, err)
			require.Contains(t, string(out), "panic: failed in "+in)
			require.NotContains(t, string(out), "the client got")
		})
	}
}

// TestFactoryHandlers: what an adapter factory registers on the namespace that it receives
// gets the first event of the first socket, and is gone when the factory fails.
func TestFactoryHandlers(t *testing.T) {
	fail := errors.New("no broker")
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		var built atomic.Int32
		f := start(t, Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
			try := int(built.Add(1))
			err := errors.Join(
				NewAckEvent[struct{}, int]("typed").Handle(n, func(context.Context, *Socket, struct{}) (int, error) { return try, nil }),
				NewEvent[struct{}]("event").Handle(n, func(context.Context, *Socket, struct{}) error { return nil }),
				n.OnRaw(func(ctx context.Context, _ *Socket, e RawEvent) error {
					return e.Ack.Respond(ctx, parser.Arguments{Values: []json.RawMessage{fmt.Append(nil, try)}})
				}),
			)
			if try == 1 {
				err = errors.Join(err, fail)
			}
			if err != nil {
				return nil, err
			}
			return memoryAdapterFactory(ctx, n)
		}})
		_, err := f.srv.Namespace(bg, "/")
		require.ErrorIs(t, err, fail)
		require.NotErrorIs(t, err, errAlreadyRegistered)
		f.namespace("/")
		p := f.dial(tr)
		f.connect(p, "/")
		p.send(`20["typed"]`)
		require.Equal(t, `30[null,2]`, p.next())
		p.send(`21["other"]`)
		require.Equal(t, `31[2]`, p.next())
		p.send(`22["event"]`)
		require.Equal(t, `32[null]`, p.next())
	})
}
