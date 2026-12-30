package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// answer is the end of a request.
type answer struct {
	value string
	err   error
}

var ask = NewAckEvent[string, string]("ask")

// request starts an EmitWithAck and returns its end.
func request(ctx context.Context, s *Socket, v string) <-chan answer {
	done := make(chan answer, 1)
	go func() {
		value, err := ask.EmitWithAck(ctx, s, v)
		done <- answer{value, err}
	}()
	return done
}

// pending returns the IDs of the requests of s that wait.
func pending(s *Socket) []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]uint64, 0, len(s.acks))
	for id := range s.acks {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func ack(id uint64, data string) parser.Packet {
	return parser.Packet{Type: parser.Ack, ID: &id, Data: []byte(data)}
}

// pausedContext stops its user at the call of Err that follows its end, so a test acts after
// the user has seen the end and before it does anything about it.
type pausedContext struct {
	context.Context
	reached, resume chan struct{}
}

func (c *pausedContext) Err() error {
	err := c.Context.Err()
	if err != nil {
		c.reached <- struct{}{}
		<-c.resume
	}
	return err
}

func TestEmitWithAck(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		f.namespace("/")
		p := f.dial(tr)
		s := f.connect(p, "/")

		// Each answer of the client, and what the caller gets.
		for i, tt := range []struct{ reply, value, err string }{
			{`[null,"result"]`, "result", ""},
			{` [ null , "result" ]`, "result", ""},
			{`[{"code":"denied","message":"not you"}]`, "", "socketio: the peer answered denied: not you"},
			{`[{"code":"denied"},"result"]`, "", "socketio: the peer answered denied: "},
			{`["text"]`, "", errNotErrorFirst.Error()},
			{`[{"message":"no code"}]`, "", errNotErrorFirst.Error()},
			{`[{"code":7}]`, "", errNotErrorFirst.Error()},
			{`["result","of a plain client"]`, "", errNotErrorFirst.Error()},
			{`[]`, "", errNotErrorFirst.Error()},
			{`[null]`, "", "socketio: invalid acknowledgement: parser: wrong number of arguments"},
			{`[null,"a","b"]`, "", "socketio: invalid acknowledgement: parser: wrong number of arguments"},
			{`[null,1]`, "", "socketio: invalid acknowledgement: "},
		} {
			done := request(bg, s, "question")
			require.Equal(t, fmt.Sprintf(`2%d["ask","question"]`, i), p.next(), "IDs start at 0")
			p.send(fmt.Sprintf(`3%d%s`, i, tt.reply))
			got := receive(t, done)
			require.Equal(t, tt.value, got.value, tt.reply)
			if tt.err == "" {
				require.NoError(t, got.err, tt.reply)
			} else {
				require.ErrorContains(t, got.err, tt.err, tt.reply)
			}
		}
		require.Empty(t, f.log.all())

		// The other forms of a payload and of a result.
		both := make(chan error, 1)
		go func() {
			got, err := NewAckEvent[Args2[Binary, int], Args2[int, Binary]]("swap").EmitWithAck(bg, s, Args2[Binary, int]{Binary("b"), 7})
			if err == nil && (got.First != 8 || string(got.Second) != "c") {
				err = fmt.Errorf("got %v", got)
			}
			both <- err
		}()
		require.Equal(t, `51-12["swap",{"_placeholder":true,"num":0},7]+b`, p.next())
		p.send(`61-12[null,8,{"_placeholder":true,"num":0}]`, "c")
		require.NoError(t, receive(t, both))
		go func() {
			_, err := NewAckEvent[struct{}, struct{}]("none").EmitWithAck(bg, s, struct{}{})
			both <- err
		}()
		require.Equal(t, `213["none"]`, p.next())
		p.send(`313[null,"ignored"]`)
		require.NoError(t, receive(t, both))
		go func() {
			got, err := NewAckEvent[message, message]("nested").EmitWithAck(bg, s, message{Text: "t", File: Binary("1")})
			if err == nil && string(got.Nested["a"][0]) != "2" {
				err = fmt.Errorf("got %v", got)
			}
			both <- err
		}()
		require.Equal(t, `51-14["nested",{"Text":"t","File":{"_placeholder":true,"num":0}}]+1`, p.next())
		p.send(`61-14[null,{"Nested":{"a":[{"_placeholder":true,"num":0}]}}]`, "2")
		require.NoError(t, receive(t, both))
		// RequestAck returns the arguments as they arrived.
		raw := make(chan parser.Arguments, 1)
		go func() { args, _ := s.RequestAck(bg, event(`["raw"]`)); raw <- args }()
		require.Equal(t, `215["raw"]`, p.next())
		p.send(`315[1,"x"]`)
		require.Equal(t, parser.Arguments{Values: []json.RawMessage{[]byte("1"), []byte(`"x"`)}}, receive(t, raw))
		f.quiet(s.ses, s)
	})

	// Answers in any order complete the request with their ID.
	t.Run("many at once", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		const requests = 100
		var done []<-chan answer
		for i := range requests {
			done = append(done, request(bg, s, fmt.Sprint(i)))
		}
		var replies []string
		for range requests {
			id, value, ok := strings.Cut(strings.TrimPrefix(p.next(), "2"), `["ask",`)
			require.True(t, ok)
			replies = append(replies, "3"+id+"[null,"+value)
		}
		rand.Shuffle(requests, func(i, j int) { replies[i], replies[j] = replies[j], replies[i] })
		for _, r := range replies {
			p.send(r)
		}
		for i, d := range done {
			require.Equal(t, answer{value: fmt.Sprint(i)}, receive(t, d))
		}
		f.quiet(s.ses, s)
	})

	// A handler can ask its client: the answer passes the handler queue.
	t.Run("in a handler", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		require.NoError(t, ask.Handle(n, func(ctx context.Context, s *Socket, v string) (string, error) {
			return ask.EmitWithAck(ctx, s, v+"?")
		}))
		p := f.dial(nil)
		f.connect(p, "/")
		p.send(`20["ask","a"]`)
		p.send(`21["ask","b"]`)
		require.Equal(t, `20["ask","a?"]`, p.next())
		p.send(`30[null,"yes"]`)
		require.Equal(t, `30[null,"yes"]`, p.next())
		require.Equal(t, `21["ask","b?"]`, p.next())
		p.send(`31[null,"no"]`)
		require.Equal(t, `31[null,"no"]`, p.next())
	})

	// The ends of a request without an answer.
	t.Run("ends", func(t *testing.T) {
		f := start(t, Options{AckTimeout: 20 * time.Millisecond})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		require.ErrorIs(t, receive(t, request(bg, s, "a")).err, ErrAckTimeout)
		require.Contains(t, p.next(), `"a"`)
		ctx, cancel := context.WithTimeout(bg, time.Hour)
		defer cancel()
		require.ErrorIs(t, receive(t, request(ctx, s, "later bound")).err, ErrAckTimeout, "the earlier bound wins")
		require.Contains(t, p.next(), `"later bound"`)
		ctx, cancel = context.WithDeadline(bg, time.Now())
		defer cancel()
		require.ErrorIs(t, receive(t, request(ctx, s, "b")).err, context.DeadlineExceeded)
		p.alive() // b was not sent
		f.quiet(s.ses, s)

		f = start(t, Options{}) // with an AckTimeout of 30 s
		f.namespace("/")
		s = f.connect(f.dial(nil), "/")
		ctx, cancel = context.WithTimeout(bg, 20*time.Millisecond)
		defer cancel()
		err := receive(t, request(ctx, s, "a")).err
		require.ErrorIs(t, err, context.DeadlineExceeded, "the earlier bound wins")
		require.NotErrorIs(t, err, ErrAckTimeout)
		f.quiet(s.ses, s)

		for name, end := range map[string]func(p *peer, s *Socket){
			"cancel":         nil,
			"Disconnect":     func(_ *peer, s *Socket) { require.NoError(t, s.Disconnect()) },
			"DISCONNECT":     func(p *peer, _ *Socket) { p.send("1") },
			"lost transport": func(p *peer, _ *Socket) { _ = p.conn.Close() },
		} {
			p := f.dial(nil)
			s := f.connect(p, "/")
			ctx, cancel := context.WithCancel(bg)
			a, b := request(ctx, s, "a"), request(bg, s, "b")
			p.next()
			p.next()
			if end == nil {
				cancel()
				require.ErrorIs(t, receive(t, a).err, context.Canceled)
				require.Len(t, pending(s), 1, "the other request goes on")
				require.NoError(t, s.Disconnect())
			} else {
				end(p, s)
				require.ErrorIs(t, receive(t, a).err, ErrSocketClosed, name)
			}
			require.ErrorIs(t, receive(t, b).err, ErrSocketClosed, name)
			cancel()
			f.quiet(s.ses, s)
			require.ErrorIs(t, receive(t, request(bg, s, "late")).err, ErrSocketClosed)
		}
		p = f.dial(nil)
		s = f.connect(p, "/")
		a := request(bg, s, "a")
		p.next()
		require.NoError(t, f.srv.Shutdown(bg))
		require.ErrorIs(t, receive(t, a).err, ErrSocketClosed)
	})

	// A late answer to A leaves the request B, which came later, alone.
	t.Run("late answer", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		f.namespace("/b")
		p := f.dial(nil)
		s := f.connect(p, "/")
		s.nsp.srv.opts.AckTimeout = 20 * time.Millisecond
		a := request(bg, s, "A")
		require.Equal(t, `20["ask","A"]`, p.next())
		require.ErrorIs(t, receive(t, a).err, ErrAckTimeout)
		s.nsp.srv.opts.AckTimeout = time.Minute
		b := request(bg, s, "B")
		require.Equal(t, `21["ask","B"]`, p.next())
		p.send(`30[null,"A"]`) // late
		p.send(`37[null,"unknown"]`)
		p.send(`3[null,"no ID"]`)
		p.alive()
		require.Equal(t, []uint64{1}, pending(s))
		p.send(`31[null,"B"]`)
		require.Equal(t, answer{value: "B"}, receive(t, b))
		p.send(`31[null,"repeated"]`)

		// An ID is not used again in the namespace, also after the client has connected to
		// it again. Another namespace counts its own.
		other := f.connect(p, "/b")
		c := request(bg, other, "C")
		require.Equal(t, `2/b,0["ask","C"]`, p.next())
		p.send("1")
		s = f.connect(p, "/")
		d := request(bg, s, "D")
		require.Equal(t, `22["ask","D"]`, p.next())
		p.send(`30[null,"A"]`) // of the socket before, and the ID of C in the other namespace
		p.send(`31[null,"B"]`)
		p.alive()
		require.Equal(t, []uint64{2}, pending(s))
		require.Equal(t, []uint64{0}, pending(other))
		p.send(`3/b,0[null,"C"]`)
		p.send(`32[null,"D"]`)
		require.Equal(t, answer{value: "C"}, receive(t, c))
		require.Equal(t, answer{value: "D"}, receive(t, d))
		f.quiet(s.ses, s, other)
		dropped := 0
		for _, line := range f.log.all() {
			if strings.HasPrefix(line, "DEBUG socketio: packet dropped") {
				dropped++
			}
		}
		require.Equal(t, 6, dropped, "one record for each answer to no request")
	})

	// A client that has lost its session answers A over the next one, as a Node client does
	// when the callback is called after it has reconnected.
	t.Run("late answer over a new session", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			f.namespace("/")
			p := f.dial(tr)
			a := request(bg, f.connect(p, "/"), "A")
			require.Equal(t, `20["ask","A"]`, p.next())
			require.NoError(t, p.conn.Close())
			require.ErrorIs(t, receive(t, a).err, ErrSocketClosed)

			p = f.dial(tr)
			s := f.connect(p, "/")
			b := request(bg, s, "B")
			require.Equal(t, `21["ask","B"]`, p.next())
			p.send(`30[null,"A"]`)
			p.alive()
			require.Equal(t, []uint64{1}, pending(s))
			p.send(`31[null,"B"]`)
			require.Equal(t, answer{value: "B"}, receive(t, b))
			f.quiet(s.ses, s)
		})
	})

	// Two ends of a request at the same time: whoever takes it out decides, and the caller
	// says so.
	t.Run("two ends", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		paused := func() (*pausedContext, context.CancelFunc) {
			ctx, cancel := context.WithCancel(bg)
			return &pausedContext{ctx, make(chan struct{}), make(chan struct{})}, cancel
		}
		start := func(ctx context.Context) (uint64, <-chan answer) {
			done := request(ctx, s, "x")
			p.next()
			ids := pending(s)
			require.Len(t, ids, 1)
			return ids[0], done
		}

		ctx, cancel := paused()
		id, done := start(ctx)
		cancel()
		receive(t, ctx.reached) // the caller has seen the end of ctx
		s.receive(ack(id, `[null,"in time"]`))
		ctx.resume <- struct{}{}
		require.Equal(t, answer{value: "in time"}, receive(t, done), "the answer had completed the request")

		ctx, cancel = paused()
		id, done = start(ctx)
		cancel()
		receive(t, ctx.reached)
		ctx.resume <- struct{}{}
		require.ErrorIs(t, receive(t, done).err, context.Canceled)
		s.receive(ack(id, `[null,"late"]`))
		require.Empty(t, pending(s))

		ctx, cancel = paused()
		_, done = start(ctx)
		cancel()
		receive(t, ctx.reached)
		require.NoError(t, s.Disconnect())
		ctx.resume <- struct{}{}
		require.ErrorIs(t, receive(t, done).err, ErrSocketClosed, "the end of the socket had completed it")
		require.Equal(t, "1", p.next())

		// The answer comes first and the end of the socket right behind it.
		for range 200 {
			s = f.connect(p, "/")
			id, done := start(bg)
			s.receive(ack(id, `[null,"first"]`))
			require.NoError(t, s.Disconnect())
			require.Equal(t, answer{value: "first"}, receive(t, done))
			require.Equal(t, "1", p.next())
		}
		f.quiet(s.ses, s)
	})

	// Every end races with every other: each request ends once, and its answer is its own.
	t.Run("race", func(t *testing.T) {
		f := start(t, Options{MaxPendingAcks: 1000, OutboundQueueGroups: 1 << 16})
		f.namespace("/")
		p := f.dial(nil)
		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				case pkt := <-p.packets:
					if pkt.Type != parser.Event {
						continue
					}
					_, args, _ := parser.EventArguments(pkt)
					if id := *pkt.ID; rand.N(4) > 0 {
						p.send(fmt.Sprintf(`3%d[null,%s]`, id, args.Values[0]))
						p.send(fmt.Sprintf(`3%d[null,"twice"]`, id))
					}
				}
			}
		})
		p.send("0")
		ses := f.opened(p)
		for range 20 {
			var s *Socket
			require.Eventually(t, func() bool {
				ses.mu.Lock()
				defer ses.mu.Unlock()
				s = ses.sockets["/"]
				return s != nil
			}, waitFor, 100*time.Microsecond)
			var requests sync.WaitGroup
			answered := make(chan struct{}, 60)
			for i := range 60 {
				requests.Go(func() {
					ctx := bg
					if i%2 == 0 {
						var cancel context.CancelFunc
						ctx, cancel = context.WithTimeout(ctx, time.Duration(i)*50*time.Microsecond)
						defer cancel()
					}
					value := fmt.Sprint(rand.N(1 << 30))
					got, err := ask.EmitWithAck(ctx, s, value)
					switch {
					case err == nil:
						answered <- struct{}{}
						if got != value {
							t.Errorf("the request %s got the answer %s", value, got)
						}
					case !errors.Is(err, ErrSocketClosed) && (i%2 != 0 || !errors.Is(err, context.DeadlineExceeded)):
						t.Errorf("the request ended with %v", err)
					}
				})
			}
			for range 5 { // of the 30 without a bound the client answers three of four
				receive(t, answered)
			}
			p.send("1")
			p.send("0")
			receive(t, s.Context().Done())
			requests.Wait()
			f.quiet(ses, s)
		}
		close(stop)
		wg.Wait()
	})
}

func TestAckLimits(t *testing.T) {
	t.Run("pending", func(t *testing.T) {
		f := start(t, Options{MaxPendingAcks: 2})
		f.namespace("/")
		f.namespace("/b")
		p := f.dial(nil)
		s, other := f.connect(p, "/"), f.connect(p, "/b")
		a := request(bg, s, "a")
		require.Equal(t, `20["ask","a"]`, p.next())
		b := request(bg, s, "b")
		require.Equal(t, `21["ask","b"]`, p.next())
		_, err := ask.EmitWithAck(bg, s, "c")
		require.ErrorIs(t, err, ErrTooManyPendingAcks)
		require.True(t, s.Connected())
		require.Equal(t, []uint64{0, 1}, pending(s))
		c := request(bg, other, "c") // each socket has its own
		require.Equal(t, `2/b,0["ask","c"]`, p.next(), "the refused request was not sent")
		require.NoError(t, s.SendPacket(bg, event(`["plain"]`)))
		require.Equal(t, `2["plain"]`, p.next())
		p.send(`30[null,"A"]`)
		require.Equal(t, answer{value: "A"}, receive(t, a))
		d := request(bg, s, "d")
		require.Equal(t, `23["ask","d"]`, p.next(), "the refused request has used up its ID")
		p.send(`33[null,"D"]`)
		p.send(`31[null,"B"]`)
		p.send(`3/b,0[null,"C"]`)
		require.Equal(t, answer{value: "B"}, receive(t, b))
		require.Equal(t, answer{value: "C"}, receive(t, c))
		require.Equal(t, answer{value: "D"}, receive(t, d))
	})

	t.Run("IDs", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		f.namespace("/b")
		p := f.dial(nil)
		s := f.connect(p, "/")
		n.acks.Store(parser.MaxID)
		last := request(bg, s, "last")
		require.Equal(t, fmt.Sprintf(`2%d["ask","last"]`, uint64(parser.MaxID)), p.next())
		for range 3 {
			_, err := ask.EmitWithAck(bg, s, "more")
			require.ErrorIs(t, err, ErrAckIDExhausted)
		}
		_, err := ask.EmitWithAck(bg, f.connect(f.dial(nil), "/"), "more")
		require.ErrorIs(t, err, ErrAckIDExhausted, "the IDs are of the namespace")
		other := request(bg, f.connect(p, "/b"), "other")
		require.Equal(t, `2/b,0["ask","other"]`, p.next())
		p.send(`3/b,0[null,"yes"]`)
		require.Equal(t, answer{value: "yes"}, receive(t, other))
		p.send(fmt.Sprintf(`3%d[null,"yes"]`, uint64(parser.MaxID)))
		require.Equal(t, answer{value: "yes"}, receive(t, last))
		p.alive()
		require.NoError(t, s.SendPacket(bg, event(`["plain"]`)))
		require.Equal(t, `2["plain"]`, p.next())
	})

	// A request that is not sent leaves nothing behind.
	t.Run("not sent", func(t *testing.T) {
		f := start(t, Options{MaxEventBytes: 128, MaxAttachments: 1, OutboundQueueGroups: 2})
		f.namespace("/")
		_, s := f.connectPoller()
		id := uint64(1)
		withID := event(`["x"]`)
		withID.ID = &id
		for name, tt := range map[string]struct {
			packet parser.Packet
			err    error
		}{
			"ACK":              {parser.Packet{Type: parser.Ack, Data: []byte(`[]`)}, parser.ErrInvalid},
			"with an ID":       {withID, parser.ErrInvalid},
			"not JSON":         {event(`["x"`), parser.ErrInvalid},
			"large":            {event(`["` + strings.Repeat("x", 160) + `"]`), ErrMessageTooLarge},
			"many attachments": {event(`["x",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]`, nil, nil), ErrTooManyAttachments},
		} {
			_, err := s.RequestAck(bg, tt.packet)
			require.ErrorIs(t, err, tt.err, name)
			require.Empty(t, pending(s), name)
		}
		_, err := NewAckEvent[chan int, string]("x").EmitWithAck(bg, s, nil)
		require.Error(t, err)
		_, err = ask.EmitWithAck(bg, s, strings.Repeat("x", 160))
		require.ErrorIs(t, err, ErrMessageTooLarge)
		require.True(t, s.Connected())
		require.Empty(t, pending(s))

		for i := range 2 {
			require.NoError(t, s.SendPacket(bg, event(fmt.Sprintf(`["n",%d]`, i))))
		}
		_, err = ask.EmitWithAck(bg, s, "over")
		require.ErrorIs(t, err, ErrWriteBufferFull)
		f.endedFor(s, "write buffer full")
		f.quiet(s.ses, s)
	})

	t.Run("nil and zero", func(t *testing.T) {
		for _, s := range []*Socket{nil, {}} {
			_, err := ask.EmitWithAck(bg, s, "a")
			require.ErrorIs(t, err, ErrSocketClosed)
			require.ErrorIs(t, NewEvent[string]("a").Emit(bg, s, "a"), ErrSocketClosed)
			require.ErrorIs(t, s.Join("a"), ErrSocketClosed)
			require.NoError(t, s.Leave("a"))
		}
	})
}

// The runtime needs no more of an Endpoint than its two methods.
type fakeEndpoint struct {
	sent  parser.Packet
	reply parser.Arguments
}

func (e *fakeEndpoint) SendPacket(_ context.Context, p parser.Packet) error { e.sent = p; return nil }

func (e *fakeEndpoint) RequestAck(_ context.Context, p parser.Packet) (parser.Arguments, error) {
	e.sent = p
	return e.reply, nil
}

func TestEventsOnEndpoint(t *testing.T) {
	e := &fakeEndpoint{reply: parser.Arguments{Values: []json.RawMessage{[]byte("null"), []byte(`"yes"`)}}}
	sent := func(err error, want string) {
		t.Helper()
		require.NoError(t, err)
		require.Equal(t, want, string(e.sent.Data))
		require.Nil(t, e.sent.ID)
	}
	sent(NewEvent[int]("n").Emit(bg, e, 7), `["n",7]`)
	sent(NewEvent[struct{}]("n").Emit(bg, e, struct{}{}), `["n"]`)
	sent(NewEvent[*int]("n").Emit(bg, e, nil), `["n",null]`)
	sent(NewEvent[[]int]("n").Emit(bg, e, []int{1, 2}), `["n",[1,2]]`)
	// The type of the descriptor tells the number of arguments, not the value.
	sent(NewEvent[any]("n").Emit(bg, e, struct{}{}), `["n",{}]`)
	sent(NewEvent[any]("n").Emit(bg, e, Args2[int, int]{1, 2}), `["n",{"First":1,"Second":2}]`)
	// Each element of an Args2 is one argument.
	sent(NewEvent[Args2[struct{}, Args2[int, int]]]("n").Emit(bg, e, Args2[struct{}, Args2[int, int]]{Second: Args2[int, int]{1, 2}}),
		`["n",{},{"First":1,"Second":2}]`)
	got, err := ask.EmitWithAck(bg, e, strings.Repeat("x", 2<<20)) // the limits are its own
	require.NoError(t, err)
	require.Equal(t, "yes", got)
}
