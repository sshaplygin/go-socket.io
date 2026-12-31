package engineio_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// goid returns the number of the goroutine.
func goid() string {
	buf := make([]byte, 64)
	return string(bytes.Fields(buf[:runtime.Stack(buf, false)])[1])
}

// TestSlowHookSlowsWriters: a writer of messages returns when the PacketWrite hook has had them,
// batches included, so what waits behind a slow hook is no more than the writes in progress. A
// reader gets a message when PacketRead has had it. Nobody calls the hook for more messages than
// those of the writes in progress.
func TestSlowHookSlowsWriters(t *testing.T) {
	const writers, batches, size = 4, 10, 50
	var read, written atomic.Int64
	var mu sync.Mutex
	calls := map[string]int{}
	hooks := &engineio.Hooks{
		PacketRead: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
			if p.Type == packet.MESSAGE {
				read.Add(1)
			}
		},
		PacketWrite: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
			if p.Type == packet.MESSAGE {
				time.Sleep(20 * time.Microsecond)
				written.Add(1)
				mu.Lock()
				calls[goid()]++
				mu.Unlock()
			}
		},
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: hooks, PayloadPreviewBytes: 16, PayloadRedactor: func(engineio.PacketPayload) []byte { return nil }})
	conn := f.openPolling(t)
	stop := f.poll(t, conn)
	batch := make([]payload.Packet, size)
	for i := range batch {
		batch[i] = payload.Packet{Frame: frame.String, Type: packet.MESSAGE, Data: []byte("message")}
	}
	var returned atomic.Int64
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for range batches {
				n, err := conn.(engineio.BatchWriter).WriteBatch(func() []payload.Packet { return batch })
				assert.NoError(t, err)
				all := returned.Add(int64(n))
				assert.GreaterOrEqual(t, written.Load(), all, "messages wait whose writer has returned")
				mu.Lock()
				assert.LessOrEqual(t, calls[goid()], writers*size)
				calls[goid()] = 0
				mu.Unlock()
			}
		})
	}
	for i := range 5 {
		answered := make(chan struct{}) // the next POST before the answer to this one could end the session
		go func() {
			defer close(answered)
			request(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "4x", nil)
		}()
		_, r, err := conn.NextReader()
		require.NoError(t, err)
		require.Equal(t, int64(i+1), read.Load())
		require.NoError(t, r.Close())
		<-answered
	}
	wg.Wait()
	require.Equal(t, int64(writers*batches*size), written.Load())
	require.NoError(t, conn.Close())
	stop()
}

// TestUpgradeBehindSlowHook: while other goroutines write and a packet hook is slow, a client that
// polls no more after the answer to its probe is upgraded: no goroutine of the upgrade waits for
// the hook calls of messages.
func TestUpgradeBehindSlowHook(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	var once sync.Once
	var log hookLog
	log.on = func(c hookCall) {
		if c.name == "PacketWrite" && c.p.Type == packet.MESSAGE {
			once.Do(func() { close(entered) })
			<-release
		}
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
	conn := f.openPolling(t)
	stop := f.poll(t, conn)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { assert.NoError(t, writeText(conn, "a message")) })
	}
	<-entered
	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	sendProbe(t, ws)
	stop()
	writePacket(t, ws, packet.UPGRADE, "")
	require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 1)[0].result)
	require.Len(t, log.find("PacketWrite"), 2, "OPEN and the message whose hook has not returned")
	close(release)
	wg.Wait()
	log.wait(t, "PacketWrite", 10)
	require.Contains(t, packets(log.find("PacketWrite")), "pong text 5 websocket", "it waited behind the messages")
}

// TestProbeAnswerReported: the answer to the probe has its PacketWrite at once, also when no poll
// comes that would bring another packet.
func TestProbeAnswerReported(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
	conn := f.openPolling(t)
	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	sendProbe(t, ws)
	require.Equal(t, "pong text 5 websocket", packets(log.wait(t, "PacketWrite", 2))[1])
}

// TestSinkBeforeRequest: the request goroutine serves the connection of an upgrade to polling, and
// a client that has gone makes that connection write its last packet at once. The race detector
// finds a sink that is set later.
func TestSinkBeforeRequest(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), Transports: []transport.Transport{&websocket.Transport{}, &polling.Transport{}}})
	for range 50 {
		_, err := f.dial(t, "", nil)
		require.NoError(t, err)
		conn := f.accept(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		w := httptest.NewRecorder()
		n := len(log.find("PacketWrite"))
		f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling&sid="+conn.ID(), nil).WithContext(ctx))
		require.Equal(t, "1", w.Body.String())
		require.Equal(t, "close text 0 polling", packets(log.wait(t, "PacketWrite", n+1))[n])
		require.NoError(t, conn.Close())
	}
}

// TestCancelledHandshakeWritesNothing: a polling handshake whose client has gone before OPEN has a
// writer sends no packet, so no PacketWrite reports one, and its poll is none of an ended session.
func TestCancelledHandshakeWritesNothing(t *testing.T) {
	var log hookLog
	log.on = func(c hookCall) {
		if c.name == "RequestRejected" && c.result == "unknown sid" {
			t.Error("the poll came after the close")
		}
	}
	srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler)})
	defer func() { _ = srv.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // the first poll ends the session
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling", nil).WithContext(ctx))
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.JSONEq(t, badRequest, w.Body.String())
	require.Equal(t, engineio.HandshakeResultInit, log.wait(t, "HandshakeEnd", 1)[0].result)
	require.Empty(t, log.find("PacketWrite"))
}

// enabledCall is a log handler that calls on in Enabled.
type enabledCall struct {
	*logtest.Recorder
	on func(slog.Level)
}

func (h enabledCall) Enabled(_ context.Context, l slog.Level) bool { h.on(l); return false }
func (h enabledCall) WithAttrs([]slog.Attr) slog.Handler           { return h }

// TestEnabledHoldsNoPoll: the server asks the log handler whether it wants the records of packets
// before it takes a poll, so an Enabled that does not return holds no other writer.
func TestEnabledHoldsNoPoll(t *testing.T) {
	var armed atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	h := enabledCall{logtest.NewRecorder(), func(l slog.Level) {
		if l == logger.LevelTrace && armed.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
	}}
	f := newGuardFixture(t, &engineio.Options{Logger: slog.New(h)})
	conn := f.openPolling(t)
	armed.Store(true)
	held := make(chan error, 1)
	go func() { held <- writeText(conn, "held") }()
	<-entered
	go func() { _ = writeText(conn, "another") }()
	_, body := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "", nil)
	require.Equal(t, "4another", body)
	close(release)
	_, body = request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "", nil)
	require.Equal(t, "4held", body)
	require.NoError(t, <-held)
}

// TestTraceAtRuntime: a handler whose level becomes TRACE gets the packets from then on.
func TestTraceAtRuntime(t *testing.T) {
	level := new(slog.LevelVar)
	var out lockedBuffer
	f := newGuardFixture(t, &engineio.Options{Logger: slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: level}))})
	ws, err := f.dial(t, "", nil)
	require.NoError(t, err)
	conn := f.accept(t)
	go readMessages(conn, nil)
	require.NoError(t, writeText(conn, "one"))
	require.NotContains(t, out.String(), "engineio: packet")
	level.Set(logger.LevelTrace)
	require.NoError(t, writeText(conn, "three"))
	require.Contains(t, out.String(), "dir=out pkt_type=message frame=text bytes=5")
	require.NoError(t, send(ws, packet.MESSAGE, "seven"))
	require.Eventually(t, func() bool { return strings.Contains(out.String(), "dir=in pkt_type=message frame=text bytes=5") }, 5*time.Second, time.Millisecond)
	require.NotContains(t, out.String(), "bytes=3")
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// waitGoroutine returns once a goroutine of the engineio packages has a stack that is, or fails
// the test.
func waitGoroutine(t *testing.T, what string, is func(stack string) bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, stack := range engineGoroutines(nil) {
			if is(stack) {
				return true
			}
		}
		return false
	}, 10*time.Second, time.Millisecond, what)
}

// readerWaits tells the stack of the reader of a session that waits for its turn to call the hook.
func readerWaits(stack string) bool {
	lines := strings.SplitN(stack, "\n", 3)
	return len(lines) == 3 && strings.Contains(lines[1], "session.(*flow).deliver(") && strings.Contains(stack, "session.(*Session).nextReader(")
}

// receive returns the next value of ch, or fails the test.
func receive[T any](t *testing.T, ch <-chan T, what string) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("no %s", what)
	}
	return v
}

// readCalls counts the calls of PacketRead by goroutine and packet type.
type readCalls struct {
	mu sync.Mutex
	n  map[string]map[packet.Type]int
}

func (c *readCalls) add(pt packet.Type) (id string) {
	id = goid()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[string]map[packet.Type]int{}
	}
	if c.n[id] == nil {
		c.n[id] = map[packet.Type]int{}
	}
	c.n[id][pt]++
	return id
}

func (c *readCalls) of(pt packet.Type) (all int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.n {
		all += n[pt]
	}
	return all
}

// TestFloodBehindUpgradeHook: a client posts a body of NOOPs while PacketRead has the PING of its
// probe. The reader waits with the first NOOP for the hook, so the POST has no answer and the server
// holds one body. The goroutine of the upgrade calls the hook for no packet of the body, and the
// upgrade succeeds. A close of the session while the reader waits, from outside or by the hook,
// ends the reader, the POST and the upgrade.
func TestFloodBehindUpgradeHook(t *testing.T) {
	const noops = 20000
	for _, end := range []string{"the upgrade goes on", "the hook closes the server", "Close", "the hook closes the session"} {
		t.Run(end, func(t *testing.T) {
			var f *guardFixture
			var conn engineio.Conn
			var calls readCalls
			upgrade := ""
			entered, release, ended := make(chan struct{}), make(chan struct{}), make(chan string, 1)
			f = newGuardFixture(t, &engineio.Options{Hooks: &engineio.Hooks{
				PacketRead: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
					id := calls.add(p.Type)
					if p.Type != packet.PING {
						return
					}
					upgrade = id
					close(entered)
					<-release
					switch end {
					case "the hook closes the server":
						assert.NoError(t, f.srv.Close())
					case "the hook closes the session":
						assert.NoError(t, conn.Close())
					}
				},
				UpgradeEnd: func(_ context.Context, _ engineio.SessionInfo, _, _ string, err error) {
					ended <- engineio.UpgradeResult(err)
				},
			}})
			conn = f.openPolling(t)
			read := make(chan struct{})
			go readMessages(conn, read)
			ws, err := f.dial(t, conn.ID(), nil)
			require.NoError(t, err)
			writePacket(t, ws, packet.PING, "probe")
			<-entered
			posted := make(chan int, 1)
			go func() {
				body := strings.TrimSuffix(strings.Repeat("6\x1e", noops), "\x1e")
				status, _ := request(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), body, nil)
				posted <- status
			}()
			waitGoroutine(t, "the reader waits for its turn", readerWaits)
			require.Empty(t, posted)
			require.Zero(t, calls.of(packet.NOOP))

			switch end {
			case "the upgrade goes on", "the hook closes the server":
				close(release)
				pt, _ := readPacket(t, ws)
				require.Equal(t, packet.PONG, pt)
				writePacket(t, ws, packet.UPGRADE, "")
				require.Equal(t, engineio.UpgradeResultOK, receive(t, ended, "end of the upgrade"))
				require.Equal(t, http.StatusOK, receive(t, posted, "answer to the POST"))
				require.Equal(t, noops, calls.of(packet.NOOP))
				require.Zero(t, calls.n[upgrade][packet.NOOP], "the goroutine of the upgrade reports packets of the reader")
			case "Close":
				require.NoError(t, conn.Close())
				receive(t, read, "end of the reader")
				receive(t, posted, "answer to the POST")
				close(release)
				require.NotEqual(t, engineio.UpgradeResultOK, receive(t, ended, "end of the upgrade"))
			default:
				close(release)
				require.NotEqual(t, engineio.UpgradeResultOK, receive(t, ended, "end of the upgrade"))
				receive(t, read, "end of the reader")
				receive(t, posted, "answer to the POST")
			}
			require.LessOrEqual(t, calls.of(packet.NOOP), noops)
		})
	}
}

// TestUpgradeWaitsBehindReaderHook: the upgrade pauses polling, which waits for a POST whose body
// the reader has not finished, while PacketRead holds the reader. Nothing that the reader needs
// waits for the upgrade: the upgrade succeeds when the hook returns, and a close of the session,
// from outside or by the hook, ends the POST, the upgrade and the reader.
func TestUpgradeWaitsBehindReaderHook(t *testing.T) {
	for _, end := range []string{"the upgrade goes on", "the hook closes the server", "Close", "the hook closes the session"} {
		t.Run(end, func(t *testing.T) {
			var f *guardFixture
			var conn engineio.Conn
			var once sync.Once
			entered, release, ended := make(chan struct{}), make(chan struct{}), make(chan string, 1)
			f = newGuardFixture(t, &engineio.Options{Hooks: &engineio.Hooks{
				PacketRead: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
					if p.Type != packet.NOOP {
						return
					}
					once.Do(func() {
						close(entered)
						<-release
						switch end {
						case "the hook closes the server":
							assert.NoError(t, f.srv.Close())
						case "the hook closes the session":
							assert.NoError(t, conn.Close())
						}
					})
				},
				UpgradeEnd: func(_ context.Context, _ engineio.SessionInfo, _, _ string, err error) {
					ended <- engineio.UpgradeResult(err)
				},
			}})
			conn = f.openPolling(t)
			read := make(chan struct{})
			go readMessages(conn, read)
			ws, err := f.dial(t, conn.ID(), nil)
			require.NoError(t, err)
			sendProbe(t, ws)
			posted := make(chan int, 1)
			go func() {
				status, _ := request(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "6\x1e6\x1e6", nil)
				posted <- status
			}()
			<-entered
			writePacket(t, ws, packet.UPGRADE, "")
			waitGoroutine(t, "the upgrade waits for the POST", func(stack string) bool {
				return strings.Contains(stack, "payload.(*pauser).Pause(")
			})

			switch end {
			case "the upgrade goes on", "the hook closes the server":
				close(release)
				require.Equal(t, engineio.UpgradeResultOK, receive(t, ended, "end of the upgrade"))
				require.Equal(t, http.StatusOK, receive(t, posted, "answer to the POST"))
			case "Close":
				require.NoError(t, conn.Close())
				receive(t, posted, "answer to the POST")
				require.Equal(t, engineio.UpgradeResultClosed, receive(t, ended, "end of the upgrade"))
				close(release)
				receive(t, read, "end of the reader")
			default:
				close(release)
				require.Equal(t, engineio.UpgradeResultClosed, receive(t, ended, "end of the upgrade"))
				receive(t, posted, "answer to the POST")
				receive(t, read, "end of the reader")
			}
		})
	}
}

// TestClosedSessionReadsNoMore: a session that is closed while its reader is inside a body reads
// and reports no other packet of that body.
func TestClosedSessionReadsNoMore(t *testing.T) {
	const noops, last = 1000, 10
	var conn engineio.Conn
	var calls atomic.Int32
	f := newGuardFixture(t, &engineio.Options{Hooks: &engineio.Hooks{
		PacketRead: func(context.Context, engineio.SessionInfo, engineio.PacketInfo) {
			if calls.Add(1) == last {
				assert.NoError(t, conn.Close())
			}
		},
	}})
	conn = f.openPolling(t)
	read := make(chan struct{})
	go readMessages(conn, read)
	request(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), strings.TrimSuffix(strings.Repeat("6\x1e", noops), "\x1e"), nil)
	receive(t, read, "end of the reader")
	require.Equal(t, int32(last), calls.Load())
}

// TestProbeBehindReaderHook: while PacketRead holds the reader, the goroutine of an upgrade reads
// the probe and answers it: it waits for no call of the hook.
func TestProbeBehindReaderHook(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f := newGuardFixture(t, &engineio.Options{Hooks: &engineio.Hooks{
		PacketRead: func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
			if p.Type == packet.NOOP {
				once.Do(func() {
					close(entered)
					<-release
				})
			}
		},
	}})
	conn := f.openPolling(t)
	go readMessages(conn, nil)
	go request(t, http.MethodPost, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "6", nil)
	<-entered
	defer close(release)
	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	sendProbe(t, ws)
}

// TestSlowReadHookKeepsHeartbeat: a client that answers each PING keeps its session, on polling
// and on websocket, when PINGs come every 50 ms and each PacketRead takes 20 ms: the reader waits
// for the hook with the PONGs too, and no PING misses its answer for that.
func TestSlowReadHookKeepsHeartbeat(t *testing.T) {
	for _, name := range []string{"polling", "websocket"} {
		t.Run(name, func(t *testing.T) {
			var log hookLog
			log.on = func(c hookCall) {
				if c.name == "PacketRead" {
					time.Sleep(20 * time.Millisecond)
				}
			}
			f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PingInterval: 50 * time.Millisecond})
			var conn engineio.Conn
			if name == "polling" {
				conn = f.openPolling(t)
				defer f.poll(t, conn)()
			} else {
				ws, err := f.dial(t, "", nil)
				require.NoError(t, err)
				conn = f.accept(t)
				go func() {
					for {
						pt, err := nextType(ws, time.Minute)
						if err != nil || pt == packet.PING && send(ws, packet.PONG, "") != nil {
							return
						}
					}
				}()
			}
			go readMessages(conn, nil)
			log.wait(t, "PongReceived", 10)
			require.Empty(t, log.find("SessionClose"))
			require.NoError(t, conn.Close())
		})
	}
}

// TestPausedPollsWaitForTheHook: a poll that the connection answers with a NOOP of its own ends when
// PacketWrite has had that NOOP. So no more of them wait behind a slow hook than there are polls
// in progress, however fast the client polls. The end of the session releases the polls.
func TestPausedPollsWaitForTheHook(t *testing.T) {
	const polls = 4
	var log hookLog
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h := log.hooks()
	written := h.PacketWrite
	h.PacketWrite = func(ctx context.Context, s engineio.SessionInfo, p engineio.PacketInfo) {
		if p.Type == packet.NOOP {
			once.Do(func() { close(entered); <-release })
		}
		written(ctx, s, p)
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: h, PingInterval: time.Hour, UpgradeTimeout: time.Hour})
	conn := f.openPolling(t)
	ctx, cancel := context.WithDeadline(t.Context(), time.Now()) // the connection answers each poll itself
	defer cancel()
	served := make(chan string, polls)
	for i := range polls {
		go func() {
			w := httptest.NewRecorder()
			f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling&sid="+conn.ID(), nil).WithContext(ctx))
			served <- w.Body.String()
		}()
		if i == 0 {
			receive(t, entered, "the hook")
			continue
		}
		require.Eventually(t, func() bool {
			waiting := 0
			for _, s := range engineGoroutines(nil) {
				if strings.Contains(s, "session.(*flow).deliver(") && strings.Contains(s, "polling.(*serverConn).ServeHTTP(") {
					waiting++
				}
			}
			return waiting == i+1
		}, 5*time.Second, time.Millisecond, "poll %d does not wait for the hook", i)
	}
	require.Empty(t, served)
	require.NoError(t, conn.Close()) // releases those that wait for their turn, not the one in the hook
	for range polls - 1 {
		require.Equal(t, "6", receive(t, served, "the answer of a poll"))
	}
	require.Empty(t, served)
	close(release)
	require.Equal(t, "6", receive(t, served, "the answer of the first poll"))
	require.Eventually(t, func() bool { return len(packets(log.find("PacketWrite"))) == 1+polls }, 5*time.Second, time.Millisecond)
}

// TestPauseWaitsForNoHook: a PacketWrite that has the NOOP with which the connection answers a poll does
// not hold an upgrade, which waits for no other goroutine's calls. The poll ends with the hook.
func TestPauseWaitsForNoHook(t *testing.T) {
	var log hookLog
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h := log.hooks()
	h.PacketWrite = func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
		if p.Type == packet.NOOP {
			once.Do(func() { close(entered); <-release })
		}
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: h, PingInterval: time.Hour, UpgradeTimeout: time.Hour})
	released := sync.OnceFunc(func() { close(release) })
	defer released()
	conn := f.openPolling(t)
	ctx, cancel := context.WithDeadline(t.Context(), time.Now()) // the connection answers the poll itself
	defer cancel()
	served := make(chan string, 1)
	go func() {
		w := httptest.NewRecorder()
		f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling&sid="+conn.ID(), nil).WithContext(ctx))
		served <- w.Body.String()
	}()
	receive(t, entered, "the hook")

	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	sendProbe(t, ws)
	writePacket(t, ws, packet.UPGRADE, "")
	require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 1)[0].result)
	require.Empty(t, served, "the poll has not waited for the hook")
	released()
	require.Equal(t, "6", receive(t, served, "the answer of the poll"))
}

// TestUpgradeWaitsForOpen: an upgrade request that waits for the opening of its session is refused as
// one of an unknown session, without an UpgradeStart, when the session does not open or has been
// closed by its SessionOpen hook.
func TestUpgradeWaitsForOpen(t *testing.T) {
	for _, name := range []string{"SessionOpen closes the session", "OPEN fails"} {
		t.Run(name, func(t *testing.T) {
			var log hookLog
			entered, release := make(chan struct{}), make(chan struct{})
			inited := make(chan engineio.Conn, 1)
			next := newAppConn(func(packet.Type) error {
				if name == "OPEN fails" {
					close(entered)
					<-release
					return errDenied
				}
				return nil
			})
			log.on = func(c hookCall) {
				if c.name == "SessionOpen" {
					close(entered)
					<-release
					_ = (<-inited).Close()
				}
			}
			var accepted atomic.Bool
			srv := engineio.NewServer(&engineio.Options{
				Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler), SessionIDGenerator: sameIDs{},
				ConnInitor: func(_ *http.Request, c engineio.Conn) { inited <- c },
				Transports: []transport.Transport{
					appTransport{func(*http.Request) (transport.Conn, error) { return next, nil }},
					namedApp{appTransport{func(*http.Request) (transport.Conn, error) { accepted.Store(true); return newAppConn(nil), nil }}, "other"},
				},
			})
			defer func() { _ = srv.Close() }()
			srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app", nil))
			receive(t, entered, "the opening")
			answer := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=other&sid=same", nil))
				answer <- w
			}()
			waitGoroutine(t, "the upgrade waits", func(s string) bool { return strings.Contains(s, "session.(*Session).beginStep(") })
			close(release)
			w := receive(t, answer, "the answer to the upgrade")
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.JSONEq(t, unknownSID, w.Body.String())
			require.False(t, accepted.Load())
			require.Empty(t, log.find("UpgradeStart"))
			if name != "OPEN fails" {
				log.wait(t, "SessionClose", 1)
			}
			log.requirePaired(t)
		})
	}
}

// TestSessionClosesAroundUpgrade: a session that closes while the transport accepts its upgrade, or
// before the probe, ends the upgrade with the result closed and closes its connection. So does one
// whose earlier upgrade has failed after the answer to the probe.
func TestSessionClosesAroundUpgrade(t *testing.T) {
	t.Run("while the upgrade is accepted", func(t *testing.T) {
		var log hookLog
		var conn engineio.Conn
		next := newAppConn(nil)
		srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), Logger: slog.New(slog.DiscardHandler), Transports: []transport.Transport{
			polling.Default, appTransport{func(*http.Request) (transport.Conn, error) { _ = conn.Close(); return next, nil }},
		}})
		defer func() { _ = srv.Close() }()
		srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling", nil))
		var err error
		conn, err = srv.Accept()
		require.NoError(t, err)
		srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app&sid="+conn.ID(), nil))
		require.Equal(t, "closed", log.wait(t, "UpgradeEnd", 1)[0].result)
		receive(t, next.done, "the close of the connection")
		log.wait(t, "SessionClose", 1)
		log.requirePaired(t)
	})
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprintf("before the probe, after a failed upgrade: %v", failed), func(t *testing.T) {
			var log hookLog
			f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PingInterval: time.Hour, UpgradeTimeout: time.Hour})
			conn := f.openPolling(t)
			n := 0
			if failed {
				ws, err := f.dial(t, conn.ID(), nil)
				require.NoError(t, err)
				sendProbe(t, ws)
				require.NoError(t, ws.Close())
				n = len(log.wait(t, "UpgradeEnd", 1))
			}
			ws, err := f.dial(t, conn.ID(), nil)
			require.NoError(t, err)
			waitGoroutine(t, "the upgrade waits for the probe", func(s string) bool {
				return strings.Contains(s, "session.(*Session).probed(") && !strings.Contains(s, "awaitUpgrade")
			})
			require.NoError(t, conn.Close())
			require.Equal(t, "closed", log.wait(t, "UpgradeEnd", n+1)[n].result)
			_, err = nextType(ws, 5*time.Second)
			require.Error(t, err)
			require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the connection is open")
			log.wait(t, "SessionClose", 1)
			log.requirePaired(t)
		})
	}
}

// TestSessionInfoAddress: the hooks of an open session get at most 1024 bytes of an address that a
// middleware has set.
func TestSessionInfoAddress(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.RemoteAddr = strings.Repeat("a", 3000)
			next.ServeHTTP(w, r)
		})
	})
	require.NoError(t, f.openPolling(t).Close())
	for _, name := range []string{"PacketWrite", "SessionOpen", "SessionClose"} {
		require.Len(t, log.wait(t, name, 1)[0].s.RemoteAddr, 1024, name)
	}
}
