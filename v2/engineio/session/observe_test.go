package session

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// unobserved returns the hooks of a server without an observer, for a test to change.
func unobserved() *internal.SessionHooks {
	hooks := *noHooks
	return &hooks
}

// logged gives s hooks that write the open and the close record to h, as those of a server do.
func logged(s *Session, h slog.Handler) *Session {
	log := slog.New(h)
	hooks := unobserved()
	hooks.SessionOpen = func(ctx context.Context, _ internal.SessionInfo) context.Context {
		log.Debug("engineio: session open")
		return ctx
	}
	hooks.SessionClose = func(_ context.Context, _ internal.SessionInfo, reason string, err error, _ time.Duration) {
		if err != nil {
			log.Debug("engineio: session close", "reason", reason, "err", err)
			return
		}
		log.Debug("engineio: session close", "reason", reason)
	}
	s.hooks = hooks
	return s
}

// openObserved opens a session over conn with hooks, as a server does.
func openObserved(t *testing.T, conn transport.Conn, name string, interval, timeout time.Duration, hooks *internal.SessionHooks) *Session {
	t.Helper()
	s, err := New(conn, "sid1", name, transport.ConnParameters{PingInterval: interval, PingTimeout: timeout}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	r := httptest.NewRequest("GET", "/", nil)
	internal.Observe(s, hooks, internal.Handshake{Ctx: r.Context(), Request: r, Start: time.Now()})
	require.NoError(t, internal.Open(s, internal.Handshake{Ctx: r.Context(), Request: r, Start: time.Now()}))
	return s
}

// TestSessionOnePingAtATime: while the PING of the session is held by a hook, the timer starts no
// other one; the PING that is due then follows as soon as the hook returns. The PacketWrite of a PING
// waits for no other packet.
func TestSessionOnePingAtATime(t *testing.T) {
	var running, most, calls, written atomic.Int32
	release := make(chan struct{})
	hooks := unobserved()
	hooks.PingSent = func(context.Context, internal.SessionInfo) {
		most.Store(max(most.Load(), running.Add(1)))
		if calls.Add(1) == 1 {
			<-release
		}
		running.Add(-1)
	}
	hooks.WritesPackets = true
	hooks.PacketWrite = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) {
		if p.Type == packet.PING {
			written.Add(1)
		}
	}
	conn := newPeerConn()
	s := openObserved(t, conn, "websocket", 10*time.Millisecond, time.Minute, hooks)
	readUntilError(s)
	require.Equal(t, packet.OPEN, conn.receive(t).pt)
	require.Equal(t, packet.PING, conn.receive(t).pt)
	require.Eventually(t, func() bool { return written.Load() == 1 }, 5*time.Second, time.Millisecond, "no PacketWrite")
	conn.send(t, packet.PONG)
	require.Eventually(t, func() bool {
		s.upgradeLocker.RLock()
		defer s.upgradeLocker.RUnlock()
		return s.pingAgain
	}, 5*time.Second, time.Millisecond, "the timer has not fired")
	require.Empty(t, conn.out)
	close(release)
	require.Equal(t, packet.PING, conn.receive(t).pt)
	conn.send(t, packet.PONG)
	require.Equal(t, packet.PING, conn.receive(t).pt)
	require.Equal(t, int32(1), most.Load())
}

// TestSessionUnaskedPong: a PONG that answers no PING moves neither the heartbeat nor the read
// deadline and has no hook, and a second answer to a PING is such a PONG.
func TestSessionUnaskedPong(t *testing.T) {
	var pongs atomic.Int32
	hooks := unobserved()
	hooks.PongReceived = func(_ context.Context, _ internal.SessionInfo, rtt time.Duration) {
		if rtt >= 0 && rtt < time.Hour {
			pongs.Add(1)
		}
	}
	conn := newPeerConn()
	s := openObserved(t, conn, "websocket", time.Hour, time.Hour, hooks)
	readUntilError(s)
	conn.receive(t)
	before := conn.deadline.Load()
	conn.send(t, packet.PONG)
	conn.send(t, packet.NOOP) // the reader has finished the PONG
	require.Equal(t, before, conn.deadline.Load())
	require.Zero(t, pongs.Load())
	s.ping()
	conn.send(t, packet.PONG)
	conn.send(t, packet.PONG)
	conn.send(t, packet.NOOP)
	require.Equal(t, int32(1), pongs.Load())
}

// callLog keeps the packets that a hook gets, by their sizes, and the goroutine of each call.
type callLog struct {
	mu   sync.Mutex
	got  []int
	goid []string
}

func (l *callLog) add(n int) {
	buf := make([]byte, 64)
	id := string(bytes.Fields(buf[:runtime.Stack(buf, false)])[1])
	l.mu.Lock()
	l.got, l.goid = append(l.got, n), append(l.goid, id)
	l.mu.Unlock()
}

func (l *callLog) sizes() []int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.got)
}

// flowOf returns the flow of the packets that a session writes, whose hook is hook.
func flowOf(hook func(n int)) *flow {
	hooks := unobserved()
	hooks.WritesPackets = true
	hooks.PacketWrite = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) { hook(p.Bytes) }
	s := &Session{hooks: hooks}
	return s.observed(true)
}

// put adds packets of type pt, each with its number as its size.
func (f *flow) put(pt packet.Type, numbers ...int) {
	for _, i := range numbers {
		f.add("websocket", frame.String, pt, make([]byte, i), false, pt == packet.MESSAGE)
	}
}

// waiters returns once n goroutines wait for their turn.
func (f *flow) waiters(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.turns) == n
	}, 5*time.Second, time.Millisecond)
}

// TestFlowTurns: while a hook is slow, each goroutine with a MESSAGE waits until the hook has had
// that MESSAGE, and calls the hook for none behind it: it hands over to the next goroutine.
func TestFlowTurns(t *testing.T) {
	const writers = 16
	entered, release := make(chan struct{}), make(chan struct{})
	var log callLog
	f := flowOf(func(n int) {
		if n == 1 {
			close(entered)
			<-release
		}
		log.add(n)
	})
	var wg sync.WaitGroup
	for i := 1; i <= writers; i++ {
		f.put(packet.MESSAGE, i)
		wg.Go(func() {
			f.deliver(true)
			assert.Contains(t, log.sizes(), i, "deliver returns before the hook has had the message")
		})
		if i == 1 {
			<-entered
		}
		f.waiters(t, i-1)
	}
	require.Empty(t, log.sizes())
	close(release)
	wg.Wait()
	slices.Sort(log.goid)
	require.Len(t, slices.Compact(log.goid), writers, "a goroutine delivers the message of another one")
	for i, n := range log.got {
		require.Equal(t, i+1, n)
	}
}

// TestFlowControl: a goroutine with a control packet, such as that of the heartbeat or of an
// upgrade, calls the hook for no MESSAGE and waits for no other goroutine. A control packet that it
// leaves is delivered by the goroutine of the MESSAGE before it.
func TestFlowControl(t *testing.T) {
	var log callLog
	entered, release := make(chan struct{}), make(chan struct{})
	f := flowOf(func(n int) {
		log.add(n)
		if n == 5 {
			close(entered)
			<-release
		}
	})
	f.put(packet.PING, 1)
	f.put(packet.MESSAGE, 2)
	f.put(packet.PING, 3)
	f.deliver(false)
	require.Equal(t, []int{1}, log.sizes())
	f.deliver(true) // the goroutine of 2
	require.Equal(t, []int{1, 2, 3}, log.sizes())

	f.put(packet.MESSAGE, 4, 5)
	done := make(chan struct{})
	go func() { defer close(done); f.deliver(true) }()
	<-entered
	f.put(packet.PONG, 6)
	returns(t, "deliver of a control packet", func() { f.deliver(false) })
	close(release)
	<-done
	require.Equal(t, []int{1, 2, 3, 4, 5, 6}, log.sizes())
	require.Zero(t, f.pending.Load())
}

// TestFlowLoose: a goroutine that waits for nobody, such as that of the heartbeat or of an upgrade,
// calls the hook for at most looseCalls packets however many loose ones come meanwhile, and a
// writer for its messages and looseCalls more; a goroutine of the flow reports the others, in order.
func TestFlowLoose(t *testing.T) {
	const last = 50
	for _, wait := range []bool{false, true} {
		var log callLog
		var f *flow
		own := 0
		done := make(chan struct{})
		f = flowOf(func(n int) {
			log.add(n)
			switch {
			case n == last:
				close(done)
			case n >= own:
				f.put(packet.NOOP, n+1) // a loose packet comes during every call
			}
		})
		if wait {
			f.put(packet.MESSAGE, 1, 2)
			own = 2
		} else {
			f.put(packet.PING, 1)
		}
		returns(t, "deliver", func() {
			f.deliver(wait)
			log.mu.Lock()
			defer log.mu.Unlock()
			buf := make([]byte, 64)
			me := string(bytes.Fields(buf[:runtime.Stack(buf, false)])[1])
			calls := 0
			for _, id := range log.goid {
				if id == me {
					calls++
				}
			}
			assert.Equal(t, own+looseCalls, calls, "calls of the goroutine that came with a packet")
		})
		returns(t, "the goroutine of the flow", func() { <-done })
		for i, n := range log.sizes() {
			require.Equal(t, i+1, n)
		}
		slices.Sort(log.goid)
		require.Len(t, slices.Compact(log.goid), 2, "one goroutine goes on")
	}
}

// TestFlowReaderWaits: the reader of the session waits with every packet, a control packet too,
// until the hook has had it. While a goroutine that waits for nobody, such as an upgrade, is in
// the hook, no more than its packet and one of the reader wait, however many the reader has to
// read; that goroutine calls the hook for none of them.
func TestFlowReaderWaits(t *testing.T) {
	const noops = 1000
	var log callLog
	var f *flow
	var most atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	f = flowOf(func(n int) {
		most.Store(max(most.Load(), f.pending.Load()))
		log.add(n)
		if n == 1 {
			close(entered)
			<-release
		}
	})
	f.add("websocket", frame.String, packet.PING, make([]byte, 1), false, false)
	upgrade := make(chan struct{})
	go func() { defer close(upgrade); f.deliver(false) }()
	<-entered
	reader := make(chan struct{})
	go func() {
		defer close(reader)
		for i := range noops {
			f.add("polling", frame.String, packet.NOOP, make([]byte, i+2), false, true)
			f.deliver(true)
			assert.Contains(t, log.sizes(), i+2, "the reader goes on before the hook has had the packet")
		}
	}()
	f.waiters(t, 1)
	require.Equal(t, int32(2), f.pending.Load())
	require.Equal(t, []int{1}, log.sizes())
	close(release)
	returns(t, "the reader", func() { <-reader })
	<-upgrade
	require.LessOrEqual(t, most.Load(), int32(2))
	require.Len(t, log.sizes(), noops+1)
	n := 0
	for _, id := range log.goid {
		if id == log.goid[0] {
			n++
		}
	}
	require.Equal(t, 1, n, "the goroutine of the upgrade calls the hook for packets of the reader")
}

// TestFlowEnds: the close of the session, which a hook can make, releases the goroutines that wait
// for their turn while the hook still runs, and no goroutine waits after it. The one that delivers
// then delivers all.
func TestFlowEnds(t *testing.T) {
	var log callLog
	var s *Session
	entered, release, released := make(chan struct{}), make(chan struct{}), make(chan struct{})
	hooks := unobserved()
	hooks.WritesPackets = true
	hooks.PacketWrite = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) {
		if p.Type != packet.MESSAGE {
			return
		}
		if log.add(p.Bytes); p.Bytes == 1 {
			close(entered)
			<-release
			assert.NoError(t, s.Close())
			returns(t, "a deliver that waited", func() { <-released })
			returns(t, "a later deliver", func() { s.out.Load().deliver(true) })
		}
	}
	s = openObserved(t, newPeerConn(), "websocket", time.Hour, time.Hour, hooks)
	f := s.out.Load()
	f.put(packet.MESSAGE, 1)
	var wg sync.WaitGroup
	wg.Go(func() { f.deliver(true) })
	<-entered
	f.put(packet.MESSAGE, 2, 3)
	go func() { f.deliver(true); close(released) }()
	f.waiters(t, 1)
	close(release)
	returns(t, "deliver", wg.Wait)
	require.Equal(t, []int{1, 2, 3}, log.sizes())
}

// TestFlowPanic: after a panic of the hook the next goroutine that waits goes on.
func TestFlowPanic(t *testing.T) {
	var log callLog
	entered, release := make(chan struct{}), make(chan struct{})
	f := flowOf(func(n int) {
		if n == 1 {
			close(entered)
			<-release
			panic("hook")
		}
		log.add(n)
	})
	f.put(packet.MESSAGE, 1)
	var wg sync.WaitGroup
	wg.Go(func() { assert.PanicsWithValue(t, "hook", func() { f.deliver(true) }) })
	<-entered
	f.put(packet.MESSAGE, 2)
	wg.Go(func() { f.deliver(true) })
	f.waiters(t, 1)
	close(release)
	returns(t, "deliver", wg.Wait)
	require.Equal(t, []int{2}, log.sizes())
}

// TestFlowKeepsNothing: the queue keeps no payload that has been delivered, nor the memory of a
// batch, and nothing at all while nobody observes the packets.
func TestFlowKeepsNothing(t *testing.T) {
	f := flowOf(func(int) {})
	f.redacts = true
	f.s.hooks.Redact = func(string, bool, internal.PacketInfo, []byte) []byte { return nil }
	f.put(packet.MESSAGE, 1, 2, 3, 4, 5)
	put := f.waiting
	f.deliver(true)
	require.Nil(t, f.waiting)
	for _, p := range append(put, f.alone[0]) {
		require.Nil(t, p.payload)
	}

	conn := newPeerConn()
	level := new(slog.LevelVar)
	hooks := unobserved()
	hooks.Log = slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: level}))
	var written atomic.Int32
	hooks.PacketWrite = func(context.Context, internal.SessionInfo, internal.PacketInfo) { written.Add(1) }
	s := openObserved(t, conn, "websocket", time.Hour, time.Hour, hooks)
	readUntilError(s)
	exchange := func() {
		conn.send(t, packet.MESSAGE)
		w, err := s.NextWriter(frame.String)
		require.NoError(t, err)
		(&sink{s, "websocket"}).Wrote(frame.String, packet.MESSAGE, nil, false) // of a connection of this module
		require.NoError(t, w.Close())
		conn.send(t, packet.NOOP) // the reader has finished the message
	}
	exchange()
	require.Nil(t, s.in.Load())
	require.Nil(t, s.out.Load())
	require.Zero(t, written.Load())
	level.Set(logger.LevelTrace) // at runtime
	exchange()
	require.Equal(t, int32(2), written.Load())
	level.Set(slog.LevelInfo)
	exchange()
	require.Equal(t, int32(2), written.Load())
	require.Zero(t, s.in.Load().pending.Load()+s.out.Load().pending.Load())
}

// TestObservedReaderFails: the reader of a packet of an application's transport, which the session
// has read for the hook, ends with the error of the transport.
func TestObservedReaderFails(t *testing.T) {
	hooks := unobserved()
	hooks.ReadsPackets = true
	hooks.PacketRead = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) { assert.Equal(t, 3, p.Bytes) }
	s := &Session{hooks: hooks}
	r := s.received("app", frame.String, packet.MESSAGE, io.NopCloser(io.MultiReader(strings.NewReader("abc"), iotest.ErrReader(errWriteFailed))), true)
	got, err := io.ReadAll(r)
	require.Equal(t, "abc", string(got))
	require.ErrorIs(t, err, errWriteFailed)
}

// TestObservedWriterClosedTwice: a second Close of the writer of an application's transport is no
// second packet.
func TestObservedWriterClosedTwice(t *testing.T) {
	f := flowOf(func(int) {})
	w := &packetCopy{WriteCloser: struct {
		io.Writer
		io.Closer
	}{io.Discard, io.NopCloser(nil)}, f: f}
	require.NoError(t, w.Close())
	require.NoError(t, w.Close())
	require.Equal(t, int32(1), f.pending.Load())
}

// TestFlowCopiesBorrowed: the redactor gets a borrowed payload as it was when it was written,
// also when the owner has changed it since.
func TestFlowCopiesBorrowed(t *testing.T) {
	f := flowOf(func(int) {})
	f.redacts = true
	var got string
	f.s.hooks.Redact = func(_ string, _ bool, _ internal.PacketInfo, payload []byte) []byte {
		got = string(payload)
		return nil
	}
	data := []byte("before")
	f.add("polling", frame.String, packet.MESSAGE, data, true, true)
	copy(data, "after!")
	f.deliver(true)
	require.Equal(t, "before", got)
}

// TestReaderFloodBehindUpgrade: a client sends control packets without end on the connection
// of the session while PacketRead has the probe of its upgrade. The reader waits with its first
// packet, so that no more than that one and the packets of the upgrade wait, and the goroutine of
// the upgrade calls the hook for its own packets only. The upgrade ends, and so does the session
// when it is closed while the reader waits, from outside or by the hook.
func TestReaderFloodBehindUpgrade(t *testing.T) {
	for _, end := range []string{"the upgrade goes on", "Close", "the hook closes the session"} {
		t.Run(end, func(t *testing.T) {
			var s *Session
			var mu sync.Mutex
			var most int32
			type call struct {
				goid string
				pt   packet.Type
			}
			calls := map[call]int{}
			upgrade := ""
			entered, release := make(chan struct{}), make(chan struct{})
			hooks := unobserved()
			hooks.ReadsPackets = true
			hooks.PacketRead = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) {
				buf := make([]byte, 64)
				id := string(bytes.Fields(buf[:runtime.Stack(buf, false)])[1])
				mu.Lock()
				most = max(most, s.in.Load().pending.Load())
				calls[call{id, p.Type}]++
				mu.Unlock()
				if p.Type != packet.PING {
					return
				}
				mu.Lock()
				upgrade = id
				mu.Unlock()
				close(entered)
				<-release
				if end == "the hook closes the session" {
					assert.NoError(t, s.Close())
				}
			}
			ended := make(chan error, 1)
			hooks.UpgradeEnd = func(_ context.Context, _ internal.SessionInfo, _, _ string, err error) { ended <- err }
			old := pausablePeer{newPeerConn()}
			s = openObserved(t, old, "polling", time.Hour, time.Hour, hooks)
			read := make(chan struct{})
			errs := readUntilError(s)
			go func() {
				defer close(read)
				for range errs {
					return
				}
			}()
			next := newPeerConn()
			s.Upgrade("websocket", next)
			next.in <- scriptedPacket{ft: frame.String, pt: packet.PING, data: "probe"}
			<-entered
			go func() { // the client: it sends without end, and polls
				for {
					select {
					case old.in <- scriptedPacket{ft: frame.String, pt: packet.NOOP}:
					case <-old.out:
					case <-old.done:
						return
					}
				}
			}()
			s.in.Load().waiters(t, 1)
			require.Equal(t, int32(2), s.in.Load().pending.Load())

			var failed *internal.FailedUpgrade
			switch end {
			case "the upgrade goes on":
				close(release)
				require.Equal(t, packet.PONG, next.receive(t).pt)
				next.send(t, packet.UPGRADE)
				returns(t, "the upgrade", func() { require.NoError(t, <-ended) })
				require.NoError(t, s.Close())
			case "Close":
				returns(t, "Close", func() { require.NoError(t, s.Close()) })
				returns(t, "NextReader", func() { <-read })
				close(release)
				returns(t, "the upgrade", func() { require.ErrorAs(t, <-ended, &failed) })
			default:
				close(release)
				returns(t, "the upgrade", func() { require.ErrorAs(t, <-ended, &failed) })
			}
			returns(t, "NextReader", func() { <-read })
			require.Eventually(t, func() bool { return s.in.Load().pending.Load() == 0 }, 5*time.Second, time.Millisecond)
			mu.Lock()
			defer mu.Unlock()
			require.LessOrEqual(t, most, int32(3), "more wait than a packet of the reader and those of the upgrade")
			// Its own packets; once the session is closed, the one that the reader has left too.
			own := calls[call{upgrade, packet.PING}] + calls[call{upgrade, packet.UPGRADE}]
			foreign := calls[call{upgrade, packet.NOOP}]
			require.LessOrEqual(t, own, 2)
			if end == "the upgrade goes on" {
				require.Zero(t, foreign)
			}
			require.LessOrEqual(t, foreign, looseCalls)
		})
	}
}

// TestFlowWriterWaitsForForeignCall: a writer whose message another goroutine has given to the hook
// returns when that call has returned, not before.
func TestFlowWriterWaitsForForeignCall(t *testing.T) {
	var log callLog
	entered, release := make(chan struct{}), make(chan struct{})
	f := flowOf(func(n int) {
		if n == 2 {
			close(entered)
			<-release
		}
		log.add(n)
	})
	f.put(packet.MESSAGE, 1, 2) // of two writers; the first one delivers both
	first := make(chan struct{})
	go func() { defer close(first); f.deliver(true) }()
	<-entered
	second := make(chan struct{})
	go func() {
		defer close(second)
		f.deliver(true)
		assert.Equal(t, []int{1, 2}, log.sizes(), "the writer returns while the hook has its message")
	}()
	f.waiters(t, 1)
	close(release)
	returns(t, "the writers", func() { <-first; <-second })
}

// heldWriters opens a session on conn whose PacketWrite holds the first MESSAGE until release is
// closed, and returns it when one writer is in the hook and another one waits for its turn.
func heldWriters(t *testing.T, conn transport.Conn) (s *Session, release chan struct{}) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hooks := unobserved()
	hooks.WritesPackets = true
	hooks.PacketWrite = func(_ context.Context, _ internal.SessionInfo, p internal.PacketInfo) {
		if p.Type == packet.MESSAGE {
			once.Do(func() {
				close(entered)
				<-release
			})
		}
	}
	s = openObserved(t, conn, "polling", time.Hour, time.Hour, hooks)
	write := func() {
		w, err := s.NextWriter(frame.String)
		if assert.NoError(t, err) {
			assert.NoError(t, w.Close())
		}
	}
	go write()
	<-entered
	go write()
	s.out.Load().waiters(t, 1)
	return s, release
}

// TestHeartbeatBehindHeldWriters: while PacketWrite holds a writer and another one waits, the
// goroutine of the heartbeat sends its PING and returns: it waits for no call of the hook.
func TestHeartbeatBehindHeldWriters(t *testing.T) {
	conn := newPeerConn()
	var pings atomic.Int32
	s, release := heldWriters(t, conn)
	defer close(release)
	s.hooks.PingSent = func(context.Context, internal.SessionInfo) { pings.Add(1) }
	returns(t, "the heartbeat", s.ping)
	require.Equal(t, int32(1), pings.Load())
}

// TestUpgradeNoopsBehindHeldWriters: while PacketWrite holds a writer and another one waits, the
// goroutine that answers the polls of an upgrade with NOOP goes on to the next one.
func TestUpgradeNoopsBehindHeldWriters(t *testing.T) {
	old := pausablePeer{newPeerConn()}
	s, release := heldWriters(t, old)
	defer close(release)
	next := newPeerConn()
	s.Upgrade("websocket", next)
	next.in <- scriptedPacket{ft: frame.String, pt: packet.PING, data: "probe"}
	for noops := 0; noops < 2; {
		if old.receive(t).pt == packet.NOOP {
			noops++
		}
	}
	require.NoError(t, next.Close()) // the client leaves, which ends the upgrade
}

// TestPongMovesReadDeadline: the PONG that answers a PING moves the read deadline.
func TestPongMovesReadDeadline(t *testing.T) {
	conn := newPeerConn()
	s := openObserved(t, conn, "websocket", time.Hour, time.Hour, unobserved())
	readUntilError(s)
	conn.receive(t)
	s.ping()
	conn.deadline.Store(0)
	conn.send(t, packet.PONG)
	conn.send(t, packet.NOOP) // the reader has finished the PONG
	require.NotZero(t, conn.deadline.Load())
}

// TestFailedPingClosesSession: a PING whose write fails ends the session, although its reader has not
// noticed anything.
func TestFailedPingClosesSession(t *testing.T) {
	conn := newPeerConn()
	s := openObserved(t, conn, "websocket", time.Hour, time.Hour, unobserved())
	conn.failWrites.Store(true)
	s.ping()
	require.True(t, s.isClosed())
	require.Equal(t, reasonTransportError, s.CloseReason())
}

// TestUpgradeNoopPace: a client that polls at once after each NOOP of an upgrade gets at most one in
// 100 ms.
func TestUpgradeNoopPace(t *testing.T) {
	old, next := pausablePeer{newPeerConn()}, newPeerConn()
	s := newTestSession(t, old, "polling")
	start := time.Now()
	s.Upgrade("websocket", next)
	probe(t, next)
	for range 4 {
		require.Equal(t, packet.NOOP, old.receive(t).pt)
	}
	require.GreaterOrEqual(t, time.Since(start), 250*time.Millisecond)
	require.NoError(t, next.Close())
}
