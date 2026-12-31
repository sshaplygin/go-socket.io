package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// volatileFlag is what the memory adapter gets for a volatile broadcast.
var volatileFlag = BroadcastFlags{Volatile: true}

// volatileLocal is a fakeLocal with VolatileDeliverer, which drops what is for a busy socket.
type volatileLocal struct {
	*fakeLocal
	busy SocketID
}

func (l volatileLocal) DeliverVolatile(ctx context.Context, sid SocketID, pkt parser.Packet) (bool, error) {
	if sid == l.busy {
		return false, nil
	}
	err := l.Deliver(ctx, sid, pkt)
	return err == nil, err
}

// plainAdapter is an adapter that does not know BroadcastFlags.Volatile.
type plainAdapter struct {
	*memoryAdapter
	flags []BroadcastFlags
}

func (a *plainAdapter) Broadcast(ctx context.Context, pkt parser.Packet, opts BroadcastOptions) (result BroadcastResult, err error) {
	a.flags = append(a.flags, opts.Flags)
	for _, sid := range a.selectLocked(opts.Rooms, opts.Except) {
		if err = errors.Join(err, a.local.Deliver(ctx, sid, pkt)); err == nil {
			result.LocalRecipients++
		}
	}
	return result, err
}

// queueState returns what ses has queued or being written, and what is only queued.
func queueState(ses *session) (count, waiting int) {
	ses.out.mu.Lock()
	defer ses.out.mu.Unlock()
	return ses.out.count, len(ses.out.groups)
}

// TestVolatile sends to a client that is known to be ready, because its queue is empty, or known not to
// be: the queue holds a message that the test does not let go.
func TestVolatile(t *testing.T) {
	number := NewEvent[int]("n")

	// stalls connect a client and then stop its reading. read lets it go on and returns the next
	// packet.
	stalls := map[string]func(f *fixture, g *gate) (s *Socket, read func() string){
		"websocket": func(f *fixture, g *gate) (*Socket, func() string) {
			p := f.dial(nil)
			s := f.connect(p, "/")
			f.queued(s.ses, 0)
			reopen := g.shut()
			f.t.Cleanup(reopen)
			return s, func() string { reopen(); return p.next() }
		},
		"polling": func(f *fixture, _ *gate) (*Socket, func() string) {
			p, s := f.connectPoller()
			var got []string
			return s, func() string {
				if len(got) == 0 {
					got = p.poll()
				}
				next := got[0][1:]
				got = got[1:]
				return next
			}
		},
	}
	for name, stall := range stalls {
		// The peer has stopped reading. The first message, volatile or not, occupies the writer.
		for _, volatile := range []bool{true, false} {
			t.Run(fmt.Sprintf("stalled/%s/first=%t", name, volatile), func(t *testing.T) {
				f, g := startGated(t, Options{OutboundQueueGroups: 4})
				f.namespace("/")
				s, read := stall(f, g)
				if !volatile {
					require.NoError(t, news.Emit(bg, s, "first"))
				}
				for i := range 10_000 {
					require.NoError(t, number.Emit(bg, s.Volatile(), i))
					if count, _ := queueState(s.ses); count != 1 {
						t.Fatalf("%d messages after %d emits", count, i)
					}
				}
				require.True(t, s.Connected())
				require.NoError(t, news.Emit(bg, s, "after"))
				if volatile {
					require.Equal(t, `2["n",0]`, read())
				} else {
					require.Equal(t, `2["news","first"]`, read())
				}
				require.Equal(t, `2["news","after"]`, read())
				f.queued(s.ses, 0)
				require.NoError(t, number.Emit(bg, s.Volatile(), -1))
				require.Equal(t, `2["n",-1]`, read(), "the client is ready again, and nothing came between")
				require.Empty(t, f.log.all())
			})
		}
	}

	// The reservation of a CONNECT task is no message, but takes its place in the budgets.
	t.Run("budgets", func(t *testing.T) {
		const free = 100
		large := strings.Repeat("x", free)
		for name, tt := range map[string]struct {
			opts  Options
			fills bool   // the reservation leaves room for no message
			drops string // beside the reservation
		}{
			"groups": {Options{OutboundQueueGroups: 1}, true, "small"},
			"bytes":  {Options{OutboundQueueBytes: controlBytes + len("/b") + free}, false, large},
		} {
			t.Run(name, func(t *testing.T) {
				f := start(t, tt.opts)
				n := f.namespace("/")
				h := newHold(t)
				f.use(f.namespace("/b"), h.middleware)
				p := f.dial(nil)
				s := f.connect(p, "/")
				f.queued(s.ses, 0)
				p.send("0/b,")
				h.next()
				require.NoError(t, news.Emit(bg, s.Volatile(), tt.drops))
				result, err := news.EmitTo(bg, n.To().Volatile(), tt.drops)
				require.NoError(t, err)
				require.Zero(t, result)
				require.ErrorIs(t, second(ask.EmitWithAck(bg, s.Volatile(), tt.drops)), ErrVolatileDropped)
				if !tt.fills {
					require.NoError(t, news.Emit(bg, s.Volatile(), "fits"))
					require.Equal(t, `2["news","fits"]`, p.next())
				}
				h.let(nil)
				ackedID(t, "0/b,", p.next())
				f.queued(s.ses, 0)
				require.NoError(t, news.Emit(bg, s.Volatile(), tt.drops))
				require.Equal(t, `2["news","`+tt.drops+`"]`, p.next())
				f.queued(s.ses, 0) // the client can have the message before its write has returned
				p.alive()
			})
		}
		// A message that the queue can never take.
		f := start(t, Options{OutboundQueueBytes: controlBytes + 1})
		f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		f.queued(s.ses, 0)
		require.NoError(t, news.Emit(bg, s.Volatile(), strings.Repeat("x", 2*controlBytes)))
		p.alive()
		require.True(t, s.Connected())
	})

	// Each recipient of a broadcast is on its own.
	t.Run("broadcast", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			o := &observer{}
			opts := Options{}
			o.watch(&opts)
			f := start(t, opts)
			n := f.namespace("/")
			h := newHold(t)
			f.onConnect(n, func(ctx context.Context, s *Socket) error {
				if s.Handshake().Auth == nil {
					return nil
				}
				return h.run(ctx, s)
			})
			seen := watchServer(t, f.srv, true)
			slow, blocked := f.connectPoller()
			require.NoError(t, news.Emit(bg, blocked, "waits"))
			var peers [3]*peer
			free := make([]*Socket, len(peers))
			for i := range peers {
				peers[i] = f.dial(tr)
				free[i] = f.connect(peers[i], "/")
				f.queued(free[i].ses, 0)
			}
			late := f.dial(tr) // it has no CONNECT ack yet
			late.send(`0{"wait":true}`)
			pending := h.next()
			require.Len(t, n.found(t), 5)

			ready := func() {
				for _, s := range free {
					f.queued(s.ses, 0)
				}
			}
			sends := map[string]func(to BroadcastOperator) (BroadcastResult, error){
				"typed": func(to BroadcastOperator) (BroadcastResult, error) {
					return NewEvent[string]("typed").EmitTo(bg, to, "v")
				},
				"packet": func(to BroadcastOperator) (BroadcastResult, error) {
					return to.SendPacket(bg, event(`["packet","v"]`))
				},
			}
			for name, send := range sends {
				ready()
				result, err := send(n.To().Volatile())
				require.NoError(t, err)
				require.Equal(t, BroadcastResult{LocalRecipients: 3}, result)
				ready()
				result, err = send(free[0].To().Volatile().Except(free[1].ID()).Local())
				require.NoError(t, err)
				require.Equal(t, BroadcastResult{LocalRecipients: 1}, result)
				for i, want := range []int{1, 1, 2} {
					for range want {
						require.Equal(t, `2["`+name+`","v"]`, peers[i].next())
					}
				}
				counts := map[string]int{}
				for _, c := range o.find("MessageQueued") {
					if e := of[EmitInfo](c); e.Event == name {
						counts[e.Socket.SocketID]++
					}
				}
				require.Equal(t, map[string]int{string(free[0].ID()): 1, string(free[1].ID()): 1, string(free[2].ID()): 2}, counts)
			}
			// An adapter of another module delivers in this way.
			ready()
			local := n.LocalSockets().(VolatileDeliverer)
			for _, tt := range []struct {
				id     SocketID
				queued bool
				err    error
			}{{free[0].ID(), true, nil}, {blocked.ID(), false, nil}, {pending.ID(), false, nil}, {"gone", false, ErrSocketClosed}} {
				queued, err := local.DeliverVolatile(bg, tt.id, event(`["one"]`))
				require.ErrorIs(t, err, tt.err)
				require.Equal(t, tt.queued, queued)
			}
			require.Equal(t, `2["one"]`, peers[0].next())

			sent := 0
			for _, x := range seen.list() {
				if x.Kind == ObserveEventSent && x.Socket == blocked {
					sent++
				}
			}
			require.Equal(t, 1, sent, "the observer sees what was queued")
			require.Equal(t, []string{`42["news","waits"]`}, slow.poll())
			h.let(nil)
			ackedID(t, "0", late.next())
			late.alive()
			for i := range peers {
				peers[i].alive()
			}

			// The errors of a broadcast are the usual ones.
			result, err := n.To().Volatile().SendPacket(bg, event(`[]`))
			require.ErrorIs(t, err, parser.ErrInvalid)
			require.Zero(t, result)
			require.ErrorIs(t, second(news.EmitTo(bg, n.To().Volatile(), strings.Repeat("x", 2<<20))), ErrMessageTooLarge)
			require.ErrorIs(t, second(news.EmitTo(bg, BroadcastOperator{}.Volatile(), "x")), ErrNamespaceClosed)
		})
	})

	t.Run("acknowledgement", func(t *testing.T) {
		o := &observer{}
		opts := Options{AckTimeout: time.Hour}
		o.watch(&opts)
		f := start(t, opts)
		f.namespace("/")
		_, blocked := f.connectPoller()
		require.NoError(t, news.Emit(bg, blocked, "waits"))
		// It returns at once: neither the client nor a timeout ends the wait.
		_, err := ask.EmitWithAck(bg, blocked.Volatile(), "x")
		require.ErrorIs(t, err, ErrVolatileDropped)
		require.ErrorIs(t, second(blocked.Volatile().RequestAck(bg, event(`["ask"]`))), ErrVolatileDropped)
		require.Empty(t, pending(blocked))
		ends := o.find("EmitEnd")
		require.Len(t, ends, 2)
		for _, c := range ends {
			require.ErrorIs(t, of[error](c), ErrVolatileDropped)
		}
		for _, c := range o.find("MessageQueued") {
			require.Equal(t, "news", of[EmitInfo](c).Event)
		}
		require.Empty(t, o.find("EventStart"))

		p := f.dial(nil)
		s := f.connect(p, "/")
		for i, tt := range []struct {
			reply string
			want  answer
		}{
			{`[null,"yes"]`, answer{"yes", nil}},
			{`[{"code":"no","message":"busy"}]`, answer{"", &AckError{Code: "no", Message: "busy"}}},
		} {
			f.queued(s.ses, 0)
			done := make(chan answer, 1)
			go func() {
				value, err := ask.EmitWithAck(bg, s.Volatile(), "q")
				done <- answer{value, err}
			}()
			text := p.next()
			id := strings.TrimSuffix(strings.TrimPrefix(text, "2"), `["ask","q"]`)
			_, err := strconv.Atoi(id)
			require.NoError(t, err, text)
			p.send("3" + id + tt.reply)
			require.Equal(t, tt.want, receive(t, done))
			require.Empty(t, pending(s))
			ends := o.wait(t, "EmitEnd", 3+i)
			require.Equal(t, tt.want.err, of[error](ends[2+i]))
		}
	})

	// What is not a drop is an error as without Volatile.
	t.Run("errors", func(t *testing.T) {
		f := start(t, Options{MaxEventBytes: 128})
		f.namespace("/")
		_, blocked := f.connectPoller()
		require.NoError(t, news.Emit(bg, blocked, "waits"))
		ready := f.connect(f.dial(nil), "/")
		f.queued(ready.ses, 0)
		done, cancel := context.WithCancel(bg)
		cancel()
		for _, s := range []*Socket{blocked, ready} {
			v := s.Volatile()
			require.ErrorIs(t, news.Emit(bg, v, strings.Repeat("x", 128)), ErrMessageTooLarge)
			require.ErrorIs(t, second(ask.EmitWithAck(bg, v, strings.Repeat("x", 128))), ErrMessageTooLarge)
			require.ErrorIs(t, v.SendPacket(bg, event(`[]`)), parser.ErrInvalid)
			require.Error(t, NewEvent[unencodable]("x").Emit(bg, v, unencodable{}))
			require.ErrorIs(t, news.Emit(done, v, "x"), context.Canceled)
			require.NoError(t, s.Disconnect())
			require.ErrorIs(t, news.Emit(bg, v, "x"), ErrSocketClosed)
			require.ErrorIs(t, second(ask.EmitWithAck(bg, v, "x")), ErrSocketClosed)
		}
		for _, s := range []*Socket{nil, {}} {
			require.ErrorIs(t, news.Emit(bg, s.Volatile(), "x"), ErrSocketClosed)
			require.ErrorIs(t, second(ask.EmitWithAck(bg, s.Volatile(), "x")), ErrSocketClosed)
		}
		q := newOutbound(1, 1)
		require.NoError(t, q.push(group{size: 1}))
		q.seal()
		require.ErrorIs(t, q.push(group{volatile: true}), ErrSocketClosed, "a drain is no drop")
		q = newOutbound(1, 1)
		q.close()
		require.ErrorIs(t, q.push(group{volatile: true, size: 2}), ErrSocketClosed, "a closed queue is no drop")
	})

	// It takes a place among the requests as any other, also when it would be dropped.
	t.Run("too many requests", func(t *testing.T) {
		f := start(t, Options{MaxPendingAcks: 1, AckTimeout: time.Hour})
		f.namespace("/")
		_, s := f.connectPoller()
		done := make(chan error, 1)
		go func() { done <- second(s.RequestAck(bg, event(`["ask"]`))) }()
		f.queued(s.ses, 1)
		require.ErrorIs(t, second(s.Volatile().RequestAck(bg, event(`["ask"]`))), ErrTooManyPendingAcks)
		require.NoError(t, s.Disconnect())
		require.ErrorIs(t, receive(t, done), ErrSocketClosed)
	})

	// Nothing is ready before the CONNECT ack.
	t.Run("OnConnect", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{ConnectTimeout: time.Hour, AckTimeout: time.Hour})
			n := f.namespace("/")
			dropped := make(chan error, 4)
			try := func(ctx context.Context, s *Socket) {
				dropped <- errors.Join(news.Emit(ctx, s.Volatile(), "volatile"), s.Volatile().SendPacket(ctx, event(`["x"]`)))
				_, err := ask.EmitWithAck(ctx, s.Volatile(), "x")
				if errors.Is(err, ErrVolatileDropped) {
					err = nil
				}
				dropped <- errors.Join(err, news.Emit(ctx, s, "held"))
			}
			f.use(n, func(ctx context.Context, s *Socket, _ json.RawMessage) error { try(ctx, s); return nil })
			f.onConnect(n, func(ctx context.Context, s *Socket) error { try(ctx, s); return nil })
			p := f.dial(tr)
			s := f.connect(p, "/")
			for range 4 {
				require.NoError(t, receive(t, dropped))
			}
			require.Equal(t, `2["news","held"]`, p.next())
			require.Equal(t, `2["news","held"]`, p.next())
			p.alive()
			require.Empty(t, pending(s))
		})
	})

	// An adapter that does not know the flag delivers to all.
	t.Run("adapter", func(t *testing.T) {
		var a *plainAdapter
		f := start(t, Options{Adapter: func(_ context.Context, n *Namespace) (Adapter, error) {
			a = &plainAdapter{memoryAdapter: newMemoryAdapter(n.LocalSockets())}
			return a, nil
		}})
		n := f.namespace("/")
		slow, blocked := f.connectPoller()
		require.NoError(t, news.Emit(bg, blocked, "waits"))
		p := f.dial(nil)
		f.connect(p, "/")
		result, err := news.EmitTo(bg, n.To().Volatile(), "all")
		require.NoError(t, err)
		require.Equal(t, BroadcastResult{LocalRecipients: 2}, result)
		require.Equal(t, []BroadcastFlags{volatileFlag}, a.flags)
		require.Equal(t, `2["news","all"]`, p.next())
		require.Equal(t, []string{`42["news","waits"]`, `42["news","all"]`}, slow.poll())

		// The in-memory adapter over a LocalSockets of an application, with and without the
		// capability.
		pkt := event(`["x"]`)
		for name, tt := range map[string]struct {
			local func(*fakeLocal) LocalSockets
			flags BroadcastFlags
			want  []SocketID
		}{
			"none":           {func(l *fakeLocal) LocalSockets { return l }, volatileFlag, []SocketID{"a", "b"}},
			"volatile":       {func(l *fakeLocal) LocalSockets { return volatileLocal{l, "a"} }, volatileFlag, []SocketID{"b"}},
			"not a volatile": {func(l *fakeLocal) LocalSockets { return volatileLocal{l, "a"} }, BroadcastFlags{}, []SocketID{"a", "b"}},
		} {
			fake := newFakeLocal("a", "b")
			m := newMemoryAdapter(tt.local(fake))
			for _, id := range []SocketID{"a", "b", "gone"} {
				m.AddAll(id, []Room{id})
			}
			result, err := m.Broadcast(bg, pkt, BroadcastOptions{Flags: tt.flags})
			require.ErrorIs(t, err, ErrSocketClosed, name)
			require.Equal(t, BroadcastResult{LocalRecipients: len(tt.want)}, result, name)
			require.Equal(t, tt.want, fake.deliveredIDs(), name)
		}
	})

	// Volatile emits, broadcasts and requests beside others: the others arrive all and in order, and
	// what arrives of the volatile ones is in the order of their emits.
	t.Run("concurrent", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			const each = 300
			f := start(t, Options{})
			n := f.namespace("/")
			p := f.dial(tr)
			s := f.connect(p, "/")
			var wg sync.WaitGroup
			for _, send := range []func(i int) error{
				func(i int) error { return NewEvent[int]("kept").Emit(bg, s, i) },
				func(i int) error { return NewEvent[int]("volatile").Emit(bg, s.Volatile(), i) },
				func(i int) error { return second(NewEvent[int]("cast").EmitTo(bg, n.To().Volatile(), i)) },
			} {
				wg.Go(func() {
					for i := range each {
						if err := send(i); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			require.NoError(t, NewEvent[int]("end").Emit(bg, s, 0))
			got := map[string][]int{}
			for {
				var name string
				var i int
				require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(p.next(), "2")), &[]any{&name, &i}))
				if name == "end" {
					break
				}
				got[name] = append(got[name], i)
			}
			require.Len(t, got["kept"], each)
			for name, order := range got {
				require.True(t, slices.IsSorted(order), name)
			}
		})
	})
}
