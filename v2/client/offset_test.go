package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const arity = "arity error"

// described is watched with a handler of each kind of descriptor, which reports its arguments. A
// failure of the arity is reported as arity.
func described(t *testing.T, s *Socket) calls {
	t.Helper()
	c := watched(t, s)
	s.OnError(func(_ context.Context, _ *Socket, err error) {
		if errors.Is(err, parser.ErrArity) {
			c <- arity
			return
		}
		c <- "error: " + err.Error()
	})
	describe(t, s, c)
	return c
}

func describe(t *testing.T, to socketio.ClientRegistration, c calls) {
	t.Helper()
	require.NoError(t, socketio.NewEvent[string]("text").HandleClient(to, func(_ context.Context, _ socketio.Endpoint, v string) error {
		c <- "text " + v
		return nil
	}))
	require.NoError(t, socketio.NewEvent[socketio.Args2[int, string]]("pair").HandleClient(to,
		func(_ context.Context, _ socketio.Endpoint, v socketio.Args2[int, string]) error {
			c <- fmt.Sprint("pair ", v.First, " ", v.Second)
			return nil
		}))
	require.NoError(t, socketio.NewEvent[struct{}]("none").HandleClient(to, func(context.Context, socketio.Endpoint, struct{}) error {
		c <- "none"
		return nil
	}))
	require.NoError(t, socketio.NewEvent[socketio.Binary]("file").HandleClient(to, func(_ context.Context, _ socketio.Endpoint, v socketio.Binary) error {
		c <- "file " + string(v)
		return nil
	}))
	require.NoError(t, socketio.NewEvent[socketio.Args2[string, socketio.Binary]]("note").HandleClient(to,
		func(_ context.Context, _ socketio.Endpoint, v socketio.Args2[string, socketio.Binary]) error {
			c <- "note " + v.First + " " + string(v.Second)
			return nil
		}))
	type nested struct {
		File  socketio.Binary
		Files []socketio.Binary
	}
	require.NoError(t, socketio.NewEvent[nested]("nested").HandleClient(to, func(_ context.Context, _ socketio.Endpoint, v nested) error {
		c <- fmt.Sprintf("nested %s %s", v.File, v.Files)
		return nil
	}))
	require.NoError(t, socketio.NewAckEvent[string, string]("ask").HandleClient(to, func(_ context.Context, _ socketio.Endpoint, v string) (string, error) {
		c <- "ask " + v
		return v, nil
	}))
}

// joins starts a Connect of the client and answers its CONNECT with ack.
func (f *fixture) joins(ack string) *peer {
	f.t.Helper()
	p, result := f.dialed()
	p.send("0" + ack)
	require.NoError(f.t, receive(f.t, result))
	return p
}

// TestClientOffsetArity is the rule for the offset that a server with connection state recovery
// appends to an event (docs/ROADMAP.md, 2.3, Offset argument).
func TestClientOffsetArity(t *testing.T) {
	const recovers = `{"sid":"a","pid":"p"}`

	t.Run("descriptors", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, tr, engineio.Options{})
			c := described(t, f.cl.base)
			p, result := f.dialed()
			p.send(`2["text","early","o"]`) // waits for the ack, and has its rule
			p.send("0" + recovers)
			require.NoError(t, receive(t, result))
			c.expect(t, "connect", "text early")
			for _, tc := range []struct{ event, want string }{
				{`["text","a"]`, "text a"},
				{`["text","a","o"]`, "text a"},
				{`["text","a", "" ]`, "text a"},
				{`["pair",1,"b"]`, "pair 1 b"},
				{`["pair",1,"b","o"]`, "pair 1 b"},
				{`["none"]`, "none"},
				{`["none","o"]`, "none"},
				{`["none",1,"b","o"]`, "none"},
				{`["ask","a","o"]`, "ask a"}, // a descriptor with a result, not asked for it
				{`["e"]`, "event"},
				{`["e","o"]`, `event "o"`},
				{`["e",1,"b","o"]`, `event 1 "b" "o"`},
				// One argument too many beside the offset, or none.
				{`["text","a","b","o"]`, arity},
				{`["pair",1,"b","c","o"]`, arity},
				{`["text"]`, arity},
				{`["pair","o"]`, arity},
				// The last argument is no offset.
				{`["text","a",1]`, arity},
				{`["text","a",null]`, arity},
				{`["text","a",["o"]]`, arity},
				// Nothing tells an offset from an argument.
				{`["text","o"]`, "text o"},
				{`["pair",1,"o"]`, "pair 1 o"},
			} {
				p.send("2" + tc.event)
				require.Equal(t, tc.want, receive(t, c), tc.event)
			}
			p.works(f.cl.base) // and nothing was answered
			f.rested(c)
		})
	})

	t.Run("error of the second decoding", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		c := described(t, f.cl.base)
		p := f.joins(recovers)
		c.expect(t, "connect")
		p.send(`2["text",7]`)
		want := receive(t, c)
		require.Contains(t, want, `error: socketio: the payload of the event "text": `)
		p.send(`2["text",7,"o"]`)
		c.expect(t, want)
	})

	// Only a payload is decoded again: a handler never runs twice, whatever it returns.
	t.Run("handlers", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		c := described(t, f.cl.base)
		require.NoError(t, socketio.NewEvent[string]("fail").HandleClient(f.cl, func(_ context.Context, _ socketio.Endpoint, v string) error {
			c <- "fail " + v
			return parser.ErrArity
		}))
		// Its payload is decoded whatever the event has, also without the offset.
		require.NoError(t, socketio.NewEvent[struct{}]("void").HandleClient(f.cl, func(context.Context, socketio.Endpoint, struct{}) error {
			c <- "void"
			return parser.ErrArity
		}))
		f.handle("raw", func(_ context.Context, _ socketio.Endpoint, e socketio.RawEvent) error {
			c <- fmt.Sprint("raw ", len(e.Args.Values))
			return parser.ErrArity
		})
		wrapped := make(calls, 16)
		describe(t, wrapper{f.cl.Socket("/w"), wrapped}, wrapped)
		p := f.joins(recovers)
		c.expect(t, "connect")
		p.send(`2["fail","a"]`)
		c.expect(t, "fail a", arity)
		p.send(`2["fail","a","o"]`)
		c.expect(t, "fail a", arity)
		p.send(`2["void","a","o"]`)
		c.expect(t, "void", arity)
		p.send(`2["raw","a","o"]`)
		c.expect(t, "raw 2", arity)
		// Only the arity starts the second decoding: an argument of the wrong type is reported as it is.
		p.send(`2["pair","x","o"]`)
		require.Contains(t, receive(t, c), `error: socketio: the payload of the event "pair": `)
		p.works(f.cl.base)
		f.rested(c)

		// A ClientRegistration around the client sees the event once, as it arrived.
		w := f.cl.Socket("/w")
		result := connects(bg, w)
		require.Equal(t, "0/w,", p.next())
		p.send(`0/w,{"sid":"w","pid":"q"}`)
		require.NoError(t, receive(t, result))
		p.send(`2/w,["text","a","o"]`)
		wrapped.expect(t, "2 arguments", "text a")
		p.works(w)
		rest(t, w, wrapped)
	})

	t.Run("without a pid", func(t *testing.T) {
		for _, ack := range []string{
			`{"sid":"a"}`, `{"sid":"a","pid":7}`, `{"pid":7,"sid":"a"}`, `{"sid":"a","pid":null}`, `{"sid":"a","pid":["p"]}`, `{"sid":"a","pid":{"p":"p"}}`,
		} {
			t.Run(ack, func(t *testing.T) {
				f := start(t, nil, engineio.Options{})
				c := described(t, f.cl.base)
				p := f.joins(ack)
				c.expect(t, "connect")
				p.send(`2["text","a","b"]`)
				p.send(`2["pair",1,"b","c"]`)
				p.send(`2["none","b"]`)
				p.send(`2["e","b"]`)
				p.send(`2["text","a"]`)
				c.expect(t, arity, arity, "none", `event "b"`, "text a")
			})
		}
	})

	// The attachments of the arguments in front of the offset stay, each in its place.
	t.Run("attachments", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, tr, engineio.Options{})
			c := described(t, f.cl.base)
			p := f.joins(recovers)
			c.expect(t, "connect")
			for _, tc := range []struct{ event, want string }{ // {n} is the placeholder of the attachment n
				{`["file",{0}]`, "file x"},
				{`["file",{0},"o"]`, "file x"},
				{`["note","a",{0}]`, "note a x"},
				{`["note","a",{0},"o"]`, "note a x"},
				{`["nested",{"File":{1},"Files":[{2},{0}]}]`, "nested y [z x]"},
				{`["nested",{"File":{1},"Files":[{2},{0}]},"o"]`, "nested y [z x]"},
				{`["none",{0},"o"]`, "none"},
				{`["e",{0},"o"]`, `event {"_placeholder":true,"num":0} "o"`},
				// One argument too many beside the offset.
				{`["file",{0},"b","o"]`, arity},
				{`["file",{0},{1},"o"]`, arity},
				{`["note","a",{0},{1},"o"]`, arity},
				// The last argument is an attachment and no offset.
				{`["text","a",{0}]`, arity},
				{`["file",{1},{0}]`, arity},
			} {
				var files []string
				event := tc.event
				for n, file := range []string{"x", "y", "z"} {
					if mark := fmt.Sprintf("{%d}", n); strings.Contains(event, mark) {
						event = strings.Replace(event, mark, fmt.Sprintf(`{"_placeholder":true,"num":%d}`, n), 1)
						files = append(files, file)
					}
				}
				p.send(fmt.Sprintf("5%d-%s", len(files), event), files...)
				require.Equal(t, tc.want, receive(t, c), tc.event)
			}
			p.works(f.cl.base) // and nothing was answered
			f.rested(c)
		})
	})

	t.Run("acknowledgements", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		c := described(t, f.cl.base)
		p := f.joins(recovers)
		c.expect(t, "connect")
		const refused = `[{"code":"invalid_payload","message":"invalid payload"}]`
		p.send(`21["ask","a","o"]`)
		c.expect(t, arity)
		require.Equal(t, "31"+refused, p.next())
		p.send(`22["text","a","o"]`)
		c.expect(t, arity)
		require.Equal(t, "32"+refused, p.next())
		p.send(`51-3["file",{"_placeholder":true,"num":0},"o"]`, "x")
		c.expect(t, arity)
		require.Equal(t, "33"+refused, p.next())

		// The answers to requests of the client.
		done := make(chan error, 1)
		go func() {
			_, err := socketio.NewAckEvent[struct{}, string]("get").EmitWithAck(bg, f.cl, struct{}{})
			done <- err
		}()
		require.Equal(t, `20["get"]`, p.next())
		p.send(`30[null,"a","o"]`)
		require.ErrorIs(t, receive(t, done), parser.ErrArity)
		go func() {
			_, err := socketio.NewAckEvent[struct{}, socketio.Binary]("get").EmitWithAck(bg, f.cl, struct{}{})
			done <- err
		}()
		require.Equal(t, `21["get"]`, p.next())
		p.send(`61-1[null,{"_placeholder":true,"num":0},"o"]`, "x")
		require.ErrorIs(t, receive(t, done), parser.ErrArity)
	})

	t.Run("namespaces", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		a, b, d := f.cl.base, f.cl.Socket("/b"), f.cl.Socket("/d")
		ca, cb, cd := described(t, a), described(t, b), described(t, d)
		p := f.joins(`{"sid":"a"}`)
		result := connects(bg, b)
		require.Equal(t, "0/b,", p.next())
		p.send(`0/b,{"sid":"b","pid":"p"}`)
		require.NoError(t, receive(t, result))
		p.open(d, "d")
		for _, s := range []*Socket{a, b, d} {
			p.send("2" + prefix(s) + `["text","a","o"]`)
		}
		ca.expect(t, "connect", arity)
		cb.expect(t, "connect", "text a")
		cd.expect(t, "connect", arity)

		// The next connection of a namespace has the rule of its own ack.
		require.NoError(t, b.Disconnect())
		require.Equal(t, "1/b,", p.next())
		cb.expect(t, "disconnect: "+clientDisconnect)
		p.open(b, "c")
		p.send(`2/b,["text","a","o"]`)
		cb.expect(t, "connect", arity)
	})

	t.Run("reconnection", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, at(0))
		c := described(t, f.cl.base)
		p := f.joins(recovers)
		p.send(`2["text","a","o"]`)
		c.expect(t, "connect", "text a")
		for _, next := range []struct{ ack, want string }{{`{"sid":"b"}`, arity}, {`{"sid":"c","pid":"q"}`, "text b"}} {
			require.NoError(t, p.conn.Close())
			require.Contains(t, receive(t, c), "disconnect: ")
			p = f.redialed() // without a pid and an offset
			p.send("0" + next.ack)
			p.send(`2["text","b","o"]`)
			c.expect(t, "connect", next.want)
		}
	})
}

// wrapper is a ClientRegistration of an application that looks at each event.
type wrapper struct {
	*Socket
	seen calls
}

func (w wrapper) RegisterEvent(name string, h socketio.ClientRawHandler) error {
	return w.Socket.RegisterEvent(name, func(ctx context.Context, to socketio.Endpoint, e socketio.RawEvent) error {
		w.seen <- fmt.Sprint(len(e.Args.Values), " arguments")
		return h(ctx, to, e)
	})
}
