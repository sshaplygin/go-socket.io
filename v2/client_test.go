package socketio

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// registration is a ClientRegistration of another package.
type registration struct {
	Endpoint
	handlers map[string]ClientRawHandler
	err      error // of RegisterEvent
}

func (r *registration) RegisterEvent(name string, h ClientRawHandler) error {
	if r.err == nil {
		r.handlers[name] = h
	}
	return r.err
}

// answers is the RawAck of an event. It refuses what limits do not admit, and with err everything.
type answers struct {
	limits parser.Limits
	err    error
	sent   []string // the ACK packets with the ID 7, and the attachments
}

func (a *answers) Respond(ctx context.Context, args parser.Arguments) error {
	if a.err != nil {
		return a.err
	}
	p, err := parser.AckPacket("/", 7, args)
	if err != nil {
		return err
	}
	g, err := sio.Encode(p, a.limits, a.limits.MaxEventBytes)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var text []string
	for _, m := range g.Messages() {
		text = append(text, string(m.Data))
	}
	a.sent = append(a.sent, strings.Join(text, "+"))
	return nil
}

// arrive calls the handler of wire, an EVENT packet without its type, as a client does. It
// returns the error of the function that is registered and the answers.
func (r *registration) arrive(t *testing.T, ctx context.Context, ack *answers, wire string, files ...string) error {
	t.Helper()
	p := parser.Packet{Type: parser.Event, Namespace: "/", Data: []byte(wire)}
	for _, f := range files {
		p.Attachments = append(p.Attachments, []byte(f))
	}
	name, args, err := parser.EventArguments(p)
	require.NoError(t, err)
	raw := RawEvent{Name: name, Args: args}
	if ack != nil {
		raw.Ack = ack
	}
	require.Contains(t, r.handlers, name)
	return r.handlers[name](ctx, r, raw)
}

// TestHandleClient: the rows of the descriptor table on a ClientRegistration, in both
// conventions: the arguments decode, the handler runs with the endpoint of the registration, a
// server that asked gets one answer, and the failure goes back to the registration.
func TestHandleClient(t *testing.T) {
	ctx := context.WithValue(context.Background(), stateKey{}, "client")
	limits := parser.Limits{MaxEventBytes: 200, MaxAttachments: 1}
	// plain is the prefix of the event names whose descriptor has the plain convention.
	const plain = "plain "
	r := &registration{handlers: map[string]ClientRawHandler{}}
	ran := 0
	entered := func(ctx context.Context, e Endpoint) {
		ran++
		require.Same(t, r, e)
		require.Equal(t, "client", ctx.Value(stateKey{}))
	}
	for _, prefix := range []string{"", plain} {
		event, ackEvent := NewEvent[string](prefix+"event"), NewAckEvent[string, string](prefix+"ack")
		swap := NewAckEvent[Args2[int, Binary], Args2[Binary, int]](prefix + "swap")
		none := NewAckEvent[struct{}, struct{}](prefix + "none")
		bad := NewAckEvent[struct{}, unencodable](prefix + "unencodable")
		if prefix != "" {
			event, ackEvent, swap, none, bad = event.PlainAck(), ackEvent.PlainAck(), swap.PlainAck(), none.PlainAck(), bad.PlainAck()
		}
		fails := func(v string) error {
			switch v {
			case "fail":
				return errPrivate
			case "code":
				return fmt.Errorf("wrapped: %w", &AckError{"busy", "try later"})
			case "long code":
				return &AckError{"busy", strings.Repeat("m", limits.MaxEventBytes)}
			}
			return nil
		}
		require.NoError(t, event.HandleClient(r, func(ctx context.Context, e Endpoint, v string) error {
			entered(ctx, e)
			return fails(v)
		}))
		require.NoError(t, ackEvent.HandleClient(r, func(ctx context.Context, e Endpoint, v string) (string, error) {
			entered(ctx, e)
			if v == "long" {
				return strings.Repeat("r", limits.MaxEventBytes), nil
			}
			return v + "!", fails(v)
		}))
		require.NoError(t, swap.HandleClient(r, func(ctx context.Context, e Endpoint, v Args2[int, Binary]) (Args2[Binary, int], error) {
			entered(ctx, e)
			return Args2[Binary, int]{v.Second, v.First}, nil
		}))
		require.NoError(t, none.HandleClient(r, func(ctx context.Context, e Endpoint, _ struct{}) (struct{}, error) {
			entered(ctx, e)
			return struct{}{}, nil
		}))
		require.NoError(t, bad.HandleClient(r, func(ctx context.Context, e Endpoint, _ struct{}) (unencodable, error) {
			entered(ctx, e)
			return unencodable{}, nil
		}))
	}

	const busy = `[{"code":"busy","message":"try later"}]`
	for _, tc := range []struct {
		name, args, file  string // the event
		errorFirst, plain string // the answer
		runs              bool
		err               error  // in the chain of the failure; nil for none
		text              string // in the failure
		handler           bool   // the record names the handler
	}{
		{"event", `"a"`, "", `[null]`, `[]`, true, nil, "", false},
		{"event", `"fail"`, "", internalReply, internalReply, true, errPrivate, errPrivate.Error(), true},
		{"event", `"code"`, "", busy, busy, true, nil, "wrapped: busy: try later", true},
		{"event", `"long code"`, "", internalReply, internalReply, true, nil, "busy: mmm", true},
		{"event", `1`, "", invalidReply, invalidReply, false, parser.ErrInvalid, "payload of the event", false},
		{"event", `"a","b"`, "", invalidReply, invalidReply, false, parser.ErrArity, "payload of the event", false},
		{"ack", `"a"`, "", `[null,"a!"]`, `["a!"]`, true, nil, "", false},
		{"ack", `"fail"`, "", internalReply, internalReply, true, errPrivate, errPrivate.Error(), true},
		{"ack", `"code"`, "", busy, busy, true, nil, "wrapped: busy: try later", true},
		{"ack", `1`, "", invalidReply, invalidReply, false, parser.ErrInvalid, "payload of the event", false},
		{"ack", `"long"`, "", internalReply, internalReply, true, ErrMessageTooLarge, "result of the event", false},
		{"swap", `1,{"_placeholder":true,"num":0}`, "b", `[null,{"_placeholder":true,"num":0},1]+b`, `[{"_placeholder":true,"num":0},1]+b`, true, nil, "", false},
		{"none", `"ignored"`, "", `[null]`, `[]`, true, nil, "", false},
		{"unencodable", ``, "", internalReply, internalReply, true, nil, "unsupported value", false},
	} {
		for prefix, reply := range map[string]string{"": tc.errorFirst, plain: tc.plain} {
			t.Run(prefix+tc.name+" "+tc.args, func(t *testing.T) {
				wire := fmt.Sprintf(`["%s%s"`, prefix, tc.name)
				if tc.args != "" {
					wire += "," + tc.args
				}
				wire += "]"
				var files []string
				header := "37"
				if tc.file != "" {
					files, header = []string{tc.file}, "61-7"
				}
				for _, ack := range []*answers{{limits: limits}, nil} {
					ran = 0
					err := r.arrive(t, ctx, ack, wire, files...)
					require.Equal(t, tc.runs, ran == 1, "the handler ran %d times", ran)
					if ack != nil {
						require.Equal(t, []string{header + reply}, ack.sent)
					}
					// A result that cannot be sent is a failure only when the server asked for it.
					if tc.text == "" || ack == nil && tc.runs && !tc.handler {
						require.NoError(t, err)
						continue
					}
					require.ErrorContains(t, err, tc.text)
					if tc.err != nil {
						require.ErrorIs(t, err, tc.err)
					}
					// The client answers nothing twice, and reports the cause itself.
					again := &answers{limits: limits}
					f := sio.Conclude(ctx, again.Respond, err)
					require.Empty(t, again.sent)
					require.Equal(t, tc.handler, f.Handler)
					require.Equal(t, err.Error(), f.Err.Error())
					require.Same(t, f.Err, errors.Unwrap(err))
				}
			})
		}
	}

	t.Run("records without a value", func(t *testing.T) {
		when := NewEvent[secretTime]("time")
		require.NoError(t, when.HandleClient(r, func(context.Context, Endpoint, secretTime) error { return nil }))
		err := r.arrive(t, ctx, nil, `["time","hunter2"]`)
		require.ErrorContains(t, err, "hunter2")
		f := sio.Conclude(ctx, nil, err)
		for _, logged := range []any{sio.Logged(err), sio.Logged(f.Err)} {
			require.NotContains(t, fmt.Sprint(logged), "hunter2")
			require.Contains(t, fmt.Sprint(logged), `payload of the event "time"`)
		}
	})

	// The connection takes no answer any more: that is no failure of the event, and the answer is
	// not replaced by another.
	t.Run("answers after the end", func(t *testing.T) {
		ended, end := context.WithCancel(ctx)
		end()
		for _, err := range []error{ErrSocketClosed, ErrWriteBufferFull, context.Canceled} {
			calls := 0
			refuse := respondFunc(func() error { calls++; return fmt.Errorf("respond: %w", err) })
			name, args, _ := parser.EventArguments(parser.Packet{Type: parser.Event, Data: []byte(`["ack","a"]`)})
			require.NoError(t, r.handlers[name](ended, r, RawEvent{Name: name, Args: args, Ack: refuse}))
			require.Equal(t, 1, calls, "after %v", err)
		}
	})

	t.Run("registration", func(t *testing.T) {
		handler := func(context.Context, Endpoint, string) error { return nil }
		ackHandler := func(context.Context, Endpoint, string) (string, error) { return "", nil }
		require.ErrorIs(t, NewEvent[string]("e").HandleClient(r, nil), errNilCallback)
		require.ErrorIs(t, NewAckEvent[string, string]("e").HandleClient(r, nil), errNilCallback)
		require.ErrorIs(t, NewEvent[string]("e").HandleClient(nil, handler), errNoClient)
		require.ErrorIs(t, NewAckEvent[string, string]("e").HandleClient(nil, ackHandler), errNoClient)
		require.NotContains(t, r.handlers, "e")
		refused := &registration{err: errPrivate}
		require.ErrorIs(t, NewEvent[string]("e").HandleClient(refused, handler), errPrivate)
		require.ErrorIs(t, NewAckEvent[string, string]("e").HandleClient(refused, ackHandler), errPrivate)
	})
}

type stateKey struct{}

// secretTime has a decode error that quotes the value.
type secretTime struct{}

func (*secretTime) UnmarshalJSON(b []byte) error { return fmt.Errorf("no time in %s", b) }

type respondFunc func() error

func (f respondFunc) Respond(context.Context, parser.Arguments) error { return f() }

// TestClientSeam: what the client package uses of this one.
func TestClientSeam(t *testing.T) {
	ctx := context.Background()
	limits := parser.Limits{MaxEventBytes: 1 << 10, MaxAttachments: 1}
	encode := func(t *testing.T, name string, files ...string) sio.Group {
		t.Helper()
		args := parser.Arguments{}
		for i, f := range files {
			args.Values = append(args.Values, []byte(fmt.Sprintf(`{"_placeholder":true,"num":%d}`, i)))
			args.Attachments = append(args.Attachments, []byte(f))
		}
		p, err := parser.EventPacket("/", nil, name, args)
		require.NoError(t, err)
		g, err := sio.Encode(p, limits, 1<<10)
		require.NoError(t, err)
		return g
	}
	// drain writes what is queued, one group at a time.
	drain := func(q sio.Queue) (texts []string) {
		for q.Wait() {
			g := q.Take()
			for _, m := range g[0].Messages() {
				texts = append(texts, string(m.Data))
			}
			q.Done(g, true)
		}
		return texts
	}

	t.Run("Encode", func(t *testing.T) {
		g := encode(t, "e", "bytes")
		ms := g.Messages()
		require.Len(t, ms, 2)
		require.Equal(t, `51-["e",{"_placeholder":true,"num":0}]`, string(ms[0].Data))
		require.Equal(t, []any{frame.String, frame.Binary, packet.MESSAGE, packet.MESSAGE}, []any{ms[0].Frame, ms[1].Frame, ms[0].Type, ms[1].Type})
		require.Equal(t, "bytes", string(ms[1].Data))
		require.Equal(t, len(ms[0].Data)+len(ms[1].Data), g.Size())

		event := func(name string, files ...[]byte) parser.Packet {
			args := parser.Arguments{Attachments: files}
			for i := range files {
				args.Values = append(args.Values, []byte(fmt.Sprintf(`{"_placeholder":true,"num":%d}`, i)))
			}
			p, err := parser.EventPacket("/", nil, name, args)
			require.NoError(t, err)
			return p
		}
		_, err := sio.Encode(event("e", nil, nil), limits, 1<<10)
		require.ErrorIs(t, err, ErrTooManyAttachments)
		_, err = sio.Encode(event(strings.Repeat("e", 1<<10)), limits, 1<<20)
		require.ErrorIs(t, err, ErrMessageTooLarge)
		small := event("ab") // 2["ab"], and the type byte of Engine.IO
		_, err = sio.Encode(small, limits, 8)
		require.NoError(t, err)
		g, err = sio.Encode(small, limits, 7)
		require.ErrorIs(t, err, ErrMessageTooLarge)
		require.NotContains(t, err.Error(), "Engine.MaxPayload")
		require.Nil(t, g)
		_, err = sio.Encode(event("e", make([]byte, 101)), limits, 100)
		require.ErrorIs(t, err, ErrMessageTooLarge)
	})

	t.Run("names", func(t *testing.T) {
		require.Equal(t, []string{"/", "/", "/a", "/a"},
			[]string{sio.NamespaceName(""), sio.NamespaceName("/"), sio.NamespaceName("a"), sio.NamespaceName("/a")})
	})

	t.Run("Hold", func(t *testing.T) {
		a, b := encode(t, "a"), encode(t, "b")
		q := sio.NewQueue(3, a.Size()+b.Size()+10)
		require.NoError(t, q.Hold(a.Size()))
		require.NoError(t, q.Hold(b.Size()))
		require.ErrorIs(t, q.Hold(11), ErrWriteBufferFull, "over the bytes")
		require.NoError(t, q.Hold(10))
		require.ErrorIs(t, q.Hold(0), ErrWriteBufferFull, "over the groups")
		q.Settle(1, 10)

		// The queue is open, and the groups go in the order of Settle, behind the first one, which
		// passes the budget as a CONNECT does.
		q.Settle(0, 0, encode(t, "first"))
		q.Settle(2, a.Size()+b.Size(), a, b)
		q.Seal()
		require.ErrorIs(t, q.Push(a), ErrSocketClosed)
		require.ErrorIs(t, q.Hold(0), ErrSocketClosed)
		q.Settle(0, 0, encode(t, "last"))
		require.False(t, q.Finish())
		q.Settle(0, 0, encode(t, "late"))
		require.Equal(t, []string{`2["first"]`, `2["a"]`, `2["b"]`, `2["last"]`}, drain(q))
		require.True(t, q.Finish(), "everything is written")
	})

	t.Run("Push", func(t *testing.T) {
		a := encode(t, "a")
		q := sio.NewQueue(2, 3*a.Size())
		require.NoError(t, q.Push(a))
		require.True(t, q.Wait())
		taken := q.Take()
		require.Len(t, taken, 1)
		require.NoError(t, q.Push(encode(t, "b")))
		require.NoError(t, q.Hold(0), "a group that is being written takes no place")
		require.ErrorIs(t, q.Hold(0), ErrWriteBufferFull, "over the groups")
		q.Settle(1, 0)
		require.ErrorIs(t, q.Hold(a.Size()+1), ErrWriteBufferFull, "its bytes count until Done")
		q.Done(taken, true)
		require.NoError(t, q.Hold(a.Size()+1))
		q.Settle(1, a.Size()+1)
		require.NoError(t, q.Push(encode(t, "c")))
		require.ErrorIs(t, q.Push(encode(t, "d")), ErrWriteBufferFull)
		require.ErrorIs(t, q.Push(encode(t, "e")), ErrSocketClosed, "the overflow has closed the queue")
		require.ErrorIs(t, q.Hold(0), ErrSocketClosed)
		require.False(t, q.Wait())
		require.Empty(t, q.Take())
	})

	t.Run("Close", func(t *testing.T) {
		q := sio.NewQueue(2, 1<<10)
		require.NoError(t, q.Push(encode(t, "a")))
		ended := make(chan bool)
		q.Close()
		go func() { ended <- q.Wait() }()
		require.False(t, <-ended)
	})

	t.Run("Conclude", func(t *testing.T) {
		respond := func(a *answers) func(context.Context, parser.Arguments) error { return a.Respond }
		require.Nil(t, sio.Conclude(ctx, respond(&answers{err: errPrivate}), nil), "a raw handler that has not answered decides so")

		for name, tc := range map[string]struct {
			err     error
			reply   string
			handler bool
		}{
			"raw error":         {errPrivate, internalReply, true},
			"raw AckError":      {fmt.Errorf("wrapped: %w", &AckError{"busy", "later"}), `[{"code":"busy","message":"later"}]`, true},
			"AckError too long": {&AckError{"busy", strings.Repeat("m", limits.MaxEventBytes)}, internalReply, true},
			"unknown event":     {sio.UnknownEvent("e"), `[{"code":"unknown_event","message":"unknown event"}]`, false},
		} {
			t.Run(name, func(t *testing.T) {
				a := &answers{limits: limits}
				f := sio.Conclude(ctx, respond(a), tc.err)
				require.Equal(t, []string{"37" + tc.reply}, a.sent)
				require.Equal(t, tc.handler, f.Handler)
				require.Equal(t, tc.err.Error(), f.Err.Error())
				require.Equal(t, f, sio.Conclude(ctx, nil, tc.err), "without an answer")
			})
		}
		require.ErrorContains(t, sio.UnknownEvent(strings.Repeat("e", 10*loggedName)), `no handler for the event "eee`)
		require.Less(t, len(sio.UnknownEvent(strings.Repeat("e", 10*loggedName)).Error()), 2*loggedName)

		// The answer of the raw handler stays: respond refuses the second one.
		calls := 0
		f := sio.Conclude(ctx, func(context.Context, parser.Arguments) error { calls++; return errAnswered }, errPrivate)
		require.Same(t, errPrivate, f.Err)
		require.Equal(t, 1, calls)
	})
}
