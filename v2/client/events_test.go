package client

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

var errPrivate = errors.New("private")

func TestClientSetters(t *testing.T) {
	f := start(t, nil, engineio.Options{})
	calls := make(calls, 16)
	set := func(name string) {
		f.cl.OnConnect(func(_ context.Context, cl *Client) error {
			if cl != f.cl {
				return errPrivate
			}
			calls <- name + " connect"
			return nil
		})
		f.cl.OnError(func(_ context.Context, cl *Client, err error) { calls <- fmt.Sprint(name, " ", err, cl == f.cl) })
		f.cl.OnDisconnect(func(ctx context.Context, cl *Client, reason string) {
			calls <- fmt.Sprint(name, " ", reason, cl == f.cl, ctx.Err())
		})
	}
	f.handle("fail", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { return errPrivate })
	set("first")
	set("second")
	p := f.connect("a")
	p.send(`2["fail"]`)
	calls.expect(t, "second connect", "second private true")
	set("third") // on a connected client
	p.send(`2["fail"]`)
	calls.expect(t, "third private true")
	p.send("1")
	calls.expect(t, "third server namespace disconnecttrue <nil>")

	f.cl.OnConnect(nil)
	f.cl.OnDisconnect(nil)
	f.cl.OnError(nil)
	p = f.connect("b")
	p.send(`2["fail"]`)
	require.Eventually(t, func() bool { return len(f.log.all()) == 3 }, waitFor, time.Millisecond)
	require.NoError(t, f.cl.Close())
	f.rested(calls)
	f.logged(
		"DEBUG socketio: handler error nsp=/ event=fail err=private",
		"DEBUG socketio: handler error nsp=/ event=fail err=private",
		"WARN socketio: handler error nsp=/ event=fail err=private",
	)
}

func TestClientOnConnect(t *testing.T) {
	t.Run("holds the events", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			entered, leave := make(chan struct{}), make(chan struct{})
			f.cl.OnConnect(func(ctx context.Context, cl *Client) error {
				close(entered)
				args, err := cl.RequestAck(ctx, event(`["ask"]`))
				if err != nil {
					return err
				}
				calls <- "answer " + string(args.Values[0])
				<-leave
				calls <- "connected"
				return ctx.Err()
			})
			p, result := f.dialed()
			p.send(`2["e",0]`) // before the ack too, which Node does with an event of a middleware
			p.send(`0{"sid":"a"}`)
			p.send(`2["e",1]`)
			require.NoError(t, receive(t, result))
			receive(t, entered)
			require.Equal(t, `20["ask"]`, p.next())
			p.send(`2["e",2]`)
			p.send("30[7]")
			calls.expect(t, "answer 7")
			f.synced(p)
			require.Empty(t, calls, "no event before OnConnect has returned")
			close(leave)
			calls.expect(t, "connected", "event 0", "event 1", "event 2")
		})
	})

	t.Run("error", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			entered, leave := make(chan struct{}, 1), make(chan struct{})
			onConnect := func(ctx context.Context, cl *Client) error {
				entered <- struct{}{}
				<-leave
				_ = cl.SendPacket(ctx, event(`["last"]`))
				return errPrivate
			}
			f.cl.OnConnect(onConnect)
			f.cl.OnError(func(ctx context.Context, cl *Client, err error) {
				calls <- fmt.Sprint("error: ", err, ctx.Err(), cl.Connected())
			})
			p := f.connect("a")
			p.send(`2["e"]`)
			f.synced(p)
			receive(t, entered)
			leave <- struct{}{}
			calls.expect(t, "error: private context canceled false")
			require.Equal(t, `2["last"]`, p.next())
			require.Equal(t, "1", p.next())
			require.Equal(t, "closed", p.next())
			f.ended()
			f.rested(calls)

			f.cl.OnError(nil)
			p = f.connect("b")
			leave <- struct{}{}
			require.Equal(t, `2["last"]`, p.next())
			require.Equal(t, "1", p.next())
			f.rested(calls)
			f.logged("DEBUG socketio: unhandled error nsp=/ err=private", "WARN socketio: unhandled error nsp=/ err=private")
		})
	})

	// The connection ends while OnConnect runs: there is nothing left to close.
	t.Run("after the end", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  func(ctx context.Context, cl *Client) error
			want []string
		}{
			{"nil", func(context.Context, *Client) error { return nil }, []string{"event done", "disconnect: " + serverDisconnect}},
			{"of the ctx", func(ctx context.Context, _ *Client) error { return fmt.Errorf("wrapped: %w", ctx.Err()) }, nil},
			{"of an emit", func(_ context.Context, cl *Client) error { return cl.SendPacket(bg, event(`["e"]`)) }, nil},
			{"another", func(context.Context, *Client) error { return errPrivate }, []string{"error: private"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := start(t, nil, engineio.Options{})
				calls := f.watch()
				f.cl.OnConnect(func(ctx context.Context, cl *Client) error {
					calls <- "connect"
					<-ctx.Done()
					return tc.err(ctx, cl)
				})
				p := f.connect("a")
				calls.expect(t, "connect")
				p.send(`2["e"]`)
				p.send("1")
				calls.expect(t, tc.want...)
				f.rested(calls)
				require.Equal(t, "closed", p.next(), "no DISCONNECT")
			})
		}
	})
}

func TestClientEvents(t *testing.T) {
	// The descriptors in both directions and conventions, against the server of this module.
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		type args = socketio.Args2[string, socketio.Binary]
		note, pair := socketio.NewEvent[args]("note"), socketio.NewAckEvent[args, args]("pair")
		reply := func(v args) (args, error) {
			switch v.First {
			case "fail":
				return args{}, errPrivate
			case "code":
				return args{}, &socketio.AckError{Code: "busy", Message: "later"}
			}
			return args{First: v.First + "!", Second: append(v.Second, 0)}, nil
		}
		srv, addr, _ := serve(t, socketio.Options{})
		n, err := srv.Namespace(bg, "/chat")
		require.NoError(t, err)
		sockets, notes := make(chan *socketio.Socket, 1), make(chan args, 2)
		require.NoError(t, n.OnConnect(func(_ context.Context, s *socketio.Socket) error { sockets <- s; return nil }))
		require.NoError(t, note.Handle(n, func(_ context.Context, _ *socketio.Socket, v args) error { notes <- v; return nil }))
		require.NoError(t, pair.Handle(n, func(_ context.Context, _ *socketio.Socket, v args) (args, error) { return reply(v) }))
		plain := socketio.NewAckEvent[args, args]("plain").PlainAck()
		require.NoError(t, plain.Handle(n, func(_ context.Context, _ *socketio.Socket, v args) (args, error) { return reply(v) }))

		cl := dialer(t, addr+"/chat", tr)
		failures := make(chan error, 8)
		cl.OnError(func(_ context.Context, _ *Client, err error) { failures <- err })
		require.NoError(t, note.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v args) error { notes <- v; return nil }))
		require.NoError(t, pair.HandleClient(cl, func(ctx context.Context, e socketio.Endpoint, v args) (args, error) {
			if v.First == "ask back" { // a handler can wait for an answer
				return pair.EmitWithAck(ctx, e, args{First: "back"})
			}
			return reply(v)
		}))
		require.NoError(t, plain.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v args) (args, error) { return reply(v) }))
		require.NoError(t, cl.Connect(bg))
		s := receive(t, sockets)

		v := args{First: "a", Second: socketio.Binary{1, 2}}
		for _, to := range []socketio.Endpoint{s, cl} {
			require.NoError(t, note.Emit(bg, to, v))
			require.Equal(t, v, receive(t, notes))
			for _, e := range []socketio.AckEvent[args, args]{pair, plain} {
				got, err := e.EmitWithAck(bg, to, v)
				require.NoError(t, err)
				require.Equal(t, args{First: "a!", Second: socketio.Binary{1, 2, 0}}, got)
				var failure *socketio.AckError
				_, err = e.EmitWithAck(bg, to, args{First: "code"})
				require.ErrorAs(t, err, &failure)
				require.Equal(t, &socketio.AckError{Code: "busy", Message: "later"}, failure)
				_, err = e.EmitWithAck(bg, to, args{First: "fail"})
				require.ErrorAs(t, err, &failure)
				require.Equal(t, "internal_error", failure.Code)
			}
		}
		got, err := pair.EmitWithAck(bg, s, args{First: "ask back"})
		require.NoError(t, err)
		require.Equal(t, "back!", got.First)

		var failure *socketio.AckError
		_, err = socketio.NewAckEvent[int, int]("nobody").EmitWithAck(bg, s, 1)
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "unknown_event", failure.Code)
		_, err = socketio.NewAckEvent[int, int]("pair").EmitWithAck(bg, s, 1)
		require.ErrorAs(t, err, &failure)
		require.Equal(t, "invalid_payload", failure.Code)
		for _, want := range []string{"busy: later", "private", "busy: later", "private", `no handler for the event "nobody"`, `the payload of the event "pair"`} {
			require.ErrorContains(t, receive(t, failures), want)
		}
	})

	t.Run("registration", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		calls := f.watch()
		require.ErrorIs(t, f.cl.RegisterEvent("e", nil), errNilHandler)
		require.ErrorIs(t, f.cl.RegisterEvent("e", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { return nil }), errAlreadyRegistered)
		p := f.connect("a")
		calls.expect(t, "connect")
		p.send(`2["late"]`)
		calls.expect(t, `error: socketio: no handler for the event "late"`)
		f.handle("late", func(_ context.Context, to socketio.Endpoint, e socketio.RawEvent) error {
			calls <- fmt.Sprint(e.Name, to == f.cl, e.Ack == nil)
			return nil
		})
		p.send(`2["late"]`)
		calls.expect(t, "latetrue true")
	})

	t.Run("raw answers", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		calls := f.watch()
		acks := make(chan socketio.RawAck, 1)
		f.handle("raw", func(ctx context.Context, _ socketio.Endpoint, e socketio.RawEvent) error {
			acks <- e.Ack
			if len(e.Args.Values) == 0 {
				return nil // it answers later
			}
			if string(e.Args.Values[0]) == `"bad"` {
				e.Args.Values[0] = []byte("{") // no JSON
			}
			if err := e.Ack.Respond(ctx, e.Args); err != nil {
				return err
			}
			return errPrivate // the event has its answer
		})
		p := f.connect("a")
		p.send(`25["raw","bad"]`)
		calls.expect(t, "connect", "error: parser: invalid Socket.IO packet")
		receive(t, acks)
		require.Equal(t, `35[{"code":"internal_error","message":"internal error"}]`, p.next())
		p.send(`26["raw",1]`)
		require.Equal(t, `36[1]`, p.next())
		calls.expect(t, "error: private")
		receive(t, acks)

		p.send(`27["raw"]`)
		late := receive(t, acks)
		done, cancel := context.WithCancel(bg)
		cancel()
		require.ErrorIs(t, late.Respond(done, socketio.RawEvent{}.Args), context.Canceled)
		require.NoError(t, late.Respond(bg, socketio.RawEvent{}.Args))
		require.Equal(t, `37[]`, p.next())
		require.ErrorIs(t, late.Respond(bg, socketio.RawEvent{}.Args), errAnswered)
		p.send(`28["raw"]`)
		old := receive(t, acks)
		p.send("1")
		calls.expect(t, "disconnect: "+serverDisconnect)
		p = f.connect("b")
		require.ErrorIs(t, old.Respond(bg, socketio.RawEvent{}.Args), socketio.ErrSocketClosed, "its connection has ended")
		f.synced(p)
	})

	// Events that the server sends right before the end are handled, then OnDisconnect.
	t.Run("before the end", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			for _, blocked := range []bool{false, true} {
				for name, end := range map[string]func(*peer){
					serverDisconnect: func(p *peer) { p.send("1") },
					"lost":           func(p *peer) { require.NoError(t, p.conn.Close()) },
				} {
					t.Run(fmt.Sprint(name, blocked), func(t *testing.T) {
						f := start(t, tr, engineio.Options{}, WithReconnection(false))
						calls := f.watch()
						leave := make(chan struct{})
						if !blocked {
							close(leave)
						}
						f.cl.OnConnect(func(context.Context, *Client) error { calls <- "connect"; <-leave; return nil })
						p := f.connect("a")
						ctx := f.ctx()
						p.send(`2["e",1]`)
						p.send(`2["e",2]`)
						f.synced(p) // what a server sends right before it drops the connection can be lost on the way
						end(p)
						receive(t, ctx.Done())
						if blocked {
							close(leave)
							calls.expect(t, "connect", "event 1 done", "event 2 done")
						} else {
							require.Equal(t, "connect", receive(t, calls))
							for _, want := range []string{"event 1", "event 2"} {
								require.Contains(t, receive(t, calls), want)
							}
						}
						last := receive(t, calls)
						if name == "lost" {
							require.Contains(t, []string{"disconnect: transport close", "disconnect: transport error"}, last)
						} else {
							require.Equal(t, "disconnect: "+name, last)
						}
						f.rested(calls)
						f.ended()
					})
				}
			}
		})
	})

	t.Run("in one read with the DISCONNECT", func(t *testing.T) {
		srv, addr, _ := serve(t, socketio.Options{})
		n, err := srv.Namespace(bg, "/")
		require.NoError(t, err)
		bye := socketio.NewEvent[int]("bye")
		require.NoError(t, n.OnConnect(func(ctx context.Context, s *socketio.Socket) error {
			for i := range 3 {
				if err := bye.Emit(ctx, s, i); err != nil {
					return err
				}
			}
			return s.Close()
		}))
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			cl := dialer(t, addr, tr)
			calls := make(calls, 8)
			require.NoError(t, bye.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, i int) error { calls <- fmt.Sprint(i); return nil }))
			cl.OnDisconnect(func(_ context.Context, _ *Client, reason string) { calls <- reason })
			require.NoError(t, cl.Connect(bg))
			calls.expect(t, "0", "1", "2", serverDisconnect)
		})
	})

	t.Run("after Close", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			leave := f.blocks("block")
			p := f.connect("a")
			p.send(`2["block"]`)
			p.send(`2["e",1]`)
			f.synced(p)
			require.NoError(t, f.cl.Close())
			close(leave)
			calls.expect(t, "connect", "disconnect: "+clientDisconnect)
			f.rested(calls)
		})
	})
}

// ctx returns the context of the connection of the client.
func (f *fixture) ctx() context.Context {
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	return f.cl.base.conn.ctx
}

// blocks registers a handler for the event called name that runs until leave is closed.
func (f *fixture) blocks(name string) (leave chan struct{}) {
	leave = make(chan struct{})
	f.handle(name, func(context.Context, socketio.Endpoint, socketio.RawEvent) error { <-leave; return nil })
	return leave
}

// TestClientPackets: the table of docs/ROADMAP.md, 2.3 v1 continuity, Packets by state.
func TestClientPackets(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		t.Run("pending", func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			request := make(chan error, 1)
			go func() {
				_, err := f.cl.RequestAck(bg, event(`["held"]`))
				request <- err
			}()
			f.held(1)
			p, result := f.dialed()
			for _, packet := range []string{"30[]", "0/other,{}", "1/other,", "4/other,{}", `2/other,["e",0]`} {
				p.send(packet)
			}
			p.send(`2["e",1]`)
			p.send(`0{"sid":"a"}`)
			require.NoError(t, receive(t, result))
			require.Equal(t, `20["held"]`, p.next(), "the ACK has not completed it")
			p.send("30[]")
			require.NoError(t, receive(t, request))
			calls.expect(t, "connect", "event 1")
			f.logged(
				"DEBUG socketio: packet dropped nsp=/ type=ACK",
				"DEBUG socketio: packet dropped nsp=/other type=CONNECT",
				"DEBUG socketio: packet dropped nsp=/other type=DISCONNECT",
				"DEBUG socketio: packet dropped nsp=/other type=CONNECT_ERROR",
				"DEBUG socketio: packet dropped nsp=/other type=EVENT",
			)
		})

		t.Run("ack without sid", func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			for _, packet := range []string{"0", "0{}", `0{"sid":""}`, `0{"sid":5}`} {
				p, result := f.dialed()
				p.send(packet)
				err := receive(t, result)
				require.ErrorIs(t, err, socketio.ErrSocketClosed)
				require.ErrorContains(t, err, parseError)
				require.Equal(t, "closed", p.next())
			}
			f.ended()
			want := "WARN socketio: unhandled error nsp=/ err=" + errNoSocketID.Error()
			f.logged(want, want, want, want)
		})

		t.Run("rejected", func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			require.NoError(t, f.cl.SendPacket(bg, event(`["held"]`)))
			p, result := f.dialed()
			p.send(`2["e"]`)
			p.send(`4{"message":"no","data":"secret"}`)
			require.EqualError(t, receive(t, result), "no")
			calls.expect(t, "error: no")
			f.ended()
			require.Equal(t, "closed", p.next(), "no DISCONNECT, and nothing that was held")
			f.rested(calls)
			f.cl.OnError(nil)
			p, result = f.dialed()
			p.send(`4{"message":"no"}`)
			require.EqualError(t, receive(t, result), "no")
			line := "DEBUG socketio: unhandled error nsp=/ err=no"
			f.logged(line, line)
		})

		t.Run("connected", func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			calls := f.watch()
			p := f.connect("a")
			calls.expect(t, "connect")
			p.send(`0{"sid":"b"}`)
			p.send(`4{"message":"no"}`)
			p.send("37[]")
			p.send("3[]")
			f.synced(p)
			require.Equal(t, socketio.SocketID("a"), f.cl.ID())
			p.send(`2["e",1]`)
			calls.expect(t, "event 1")
			p.send("1")
			calls.expect(t, "disconnect: "+serverDisconnect)
			require.Equal(t, "closed", p.next(), "no DISCONNECT")
			f.ended()
			f.rested(calls)
			f.logged(
				"DEBUG socketio: packet dropped nsp=/ type=CONNECT",
				"DEBUG socketio: packet dropped nsp=/ type=CONNECT_ERROR",
				"DEBUG socketio: packet dropped nsp=/ type=ACK",
				"DEBUG socketio: packet dropped nsp=/ type=ACK",
			)
		})
	})

	// What arrives while the session drains is dropped, a malformed packet too.
	t.Run("ended", func(t *testing.T) {
		tr := &gated{Transport: websocket.Default}
		tr.shut()()
		f := start(t, tr, engineio.Options{})
		calls := f.watch()
		p := f.connect("a")
		calls.expect(t, "connect")
		reopen := tr.shut()
		require.NoError(t, f.cl.SendPacket(bg, event(`["last"]`)))
		require.NoError(t, f.cl.Close())
		calls.expect(t, "disconnect: "+clientDisconnect)
		packets := []string{`0{"sid":"b"}`, `4{"message":"no"}`, "1", `2["e"]`, "30[]", "malformed", `2["e"]`}
		for _, packet := range packets {
			p.send(packet)
		}
		tr.waitRead(t, int64(2+len(packets))+1) // after OPEN, the ack and these
		reopen()
		require.Equal(t, `2["last"]`, p.next())
		require.Equal(t, "1", p.next())
		require.Equal(t, "closed", p.next())
		f.rested(calls)
		require.Empty(t, f.log.all())
	})
}
