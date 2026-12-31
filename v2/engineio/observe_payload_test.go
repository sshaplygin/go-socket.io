package engineio_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// redacted keeps the packets that a redactor gets, by session and direction.
type redacted struct {
	mu   sync.Mutex
	got  map[string][]string
	busy map[string]bool
	bad  []string
}

func (r *redacted) redact(p engineio.PacketPayload) []byte {
	key := p.SID + " " + p.Direction.String()
	r.mu.Lock()
	if r.busy[key] {
		r.bad = append(r.bad, "two calls at the same time for "+key)
	}
	r.busy[key] = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.busy[key] = false
		r.mu.Unlock()
	}()
	text := string(p.Payload)
	if p.Frame == frame.Binary {
		text = strconv.Itoa(int(binary.BigEndian.Uint32(p.Payload)))
	}
	r.mu.Lock()
	r.got[key] = append(r.got[key], fmt.Sprintf("%v:%s", p.Type, text))
	r.mu.Unlock()
	return nil
}

// messages returns the numbers of the MESSAGE packets of key and the types of the others.
func (r *redacted) messages(key string) (numbers []int, others []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.got[key] {
		if text, ok := strings.CutPrefix(p, "message:"); ok {
			n, _ := strconv.Atoi(text)
			numbers = append(numbers, n)
		} else {
			others = append(others, p[:strings.Index(p, ":")])
		}
	}
	return numbers, others
}

// TestRedactorOrder: with previews on, the redactor gets every packet with its session ID and
// direction, in the order of the packets of that session and direction, one at a time, from
// polling bodies and websocket messages, batches included, and across an upgrade.
func TestRedactorOrder(t *testing.T) {
	const sessions, each = 4, 60
	red := &redacted{got: map[string][]string{}, busy: map[string]bool{}}
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PayloadPreviewBytes: 16, PayloadRedactor: red.redact, PingInterval: time.Hour})
	conns := make([]engineio.Conn, sessions)
	for i := range conns {
		conns[i] = f.openPolling(t)
	}
	var wg sync.WaitGroup
	for _, conn := range conns {
		wg.Go(func() { f.exchange(t, conn, each) })
	}
	wg.Wait()

	var all []int
	for i := range 2 * each {
		all = append(all, i)
	}
	for _, conn := range conns {
		log.wait(t, "UpgradeEnd", sessions)
		in, control := red.messages(conn.ID() + " in")
		require.Equal(t, all, in)
		require.Equal(t, []string{"ping", "upgrade"}, control)
		require.Eventually(t, func() bool {
			out, _ := red.messages(conn.ID() + " out")
			return len(out) == len(all)
		}, 5*time.Second, time.Millisecond)
		out, control := red.messages(conn.ID() + " out")
		require.Equal(t, all, out)
		require.Equal(t, "open", control[0])
		require.Contains(t, control, "pong")
	}
	require.Empty(t, red.bad)
	for _, c := range log.find("PacketRead", "PacketWrite") {
		require.Empty(t, c.p.Preview)
		if c.p.Frame == frame.Binary {
			require.Equal(t, 4, c.p.Bytes, "the true size without a preview")
		}
	}
}

// exchange sends the numbers from 0 to 2n-1 in both directions, the first half on polling, in
// batches, and the second half on websocket after an upgrade.
func (f *guardFixture) exchange(t *testing.T, conn engineio.Conn, n int) {
	pollURL := f.url + "/?EIO=4&transport=polling&sid=" + conn.ID()
	read := func(count int) {
		for range count {
			_, r, err := conn.NextReader()
			if err != nil {
				t.Errorf("read: %v", err)
				return
			}
			_ = r.Close()
		}
	}
	const batch = 20
	for i := 0; i < n; i += batch {
		packets := make([]payload.Packet, batch)
		for j := range packets {
			packets[j] = numbered(i + j)
		}
		body, _, err := payload.EncodeBatch(packets, 1<<20)
		if err != nil {
			t.Errorf("encode: %v", err)
			return
		}
		var wg sync.WaitGroup
		wg.Go(func() { read(batch) })
		wg.Go(func() { request(t, http.MethodPost, pollURL, string(body), nil) })
		wg.Go(func() { request(t, http.MethodGet, pollURL, "", nil) })
		if _, err := conn.(engineio.BatchWriter).WriteBatch(func() []payload.Packet { return packets }); err != nil {
			t.Errorf("batch: %v", err)
		}
		wg.Wait()
	}
	ws, err := f.dial(t, conn.ID(), nil)
	if err != nil {
		t.Errorf("dial: %v", err)
		return
	}
	upgradeTo(t, ws, conn)
	var wg sync.WaitGroup
	wg.Go(func() { read(n) })
	wg.Go(func() {
		for i := n; i < 2*n; i++ {
			_ = writeNumber(ws.NextWriter, i)
		}
	})
	for i := n; i < 2*n; i++ {
		_ = writeNumber(func(ft frame.Type, _ packet.Type) (writeCloser, error) { return conn.NextWriter(ft) }, i)
	}
	wg.Wait()
}

type writeCloser = interface {
	Write([]byte) (int, error)
	Close() error
}

func writeNumber[W writeCloser](next func(frame.Type, packet.Type) (W, error), i int) error {
	p := numbered(i)
	w, err := next(p.Frame, p.Type)
	if err != nil {
		return err
	}
	if _, err = w.Write(p.Data); err != nil {
		return err
	}
	return w.Close()
}

// TestRedactorOrderConcurrentWriters: the redactor gets the packets of concurrent writers in the
// order in which the client receives them.
func TestRedactorOrderConcurrentWriters(t *testing.T) {
	const writers, each = 8, 40
	red := &redacted{got: map[string][]string{}, busy: map[string]bool{}}
	f := newGuardFixture(t, &engineio.Options{Hooks: (&hookLog{}).hooks(), PayloadPreviewBytes: 16, PayloadRedactor: red.redact, PingInterval: time.Hour})
	ws, err := f.dial(t, "", nil)
	require.NoError(t, err)
	pt, _ := readPacket(t, ws)
	require.Equal(t, packet.OPEN, pt)
	conn := f.accept(t)
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range each {
				_ = writeText(conn, strconv.Itoa(w*each+i))
			}
		})
	}
	var received []int
	for range writers * each {
		_, data := readPacket(t, ws)
		n, err := strconv.Atoi(data)
		require.NoError(t, err)
		received = append(received, n)
	}
	wg.Wait()
	got, _ := red.messages(conn.ID() + " out")
	require.Equal(t, received, got)
	require.Empty(t, red.bad)
}

// TestRedactorPreview: Preview is what the redactor returns, cut at PayloadPreviewBytes and with
// no room behind it, and the record has it at TRACE only. Without a redactor, with a limit of 0
// or without a consumer, there is no preview and the redactor is not called.
func TestRedactorPreview(t *testing.T) {
	secret := "secret" + strings.Repeat("x", 300)
	redactor := func(p engineio.PacketPayload) []byte {
		if p.Type != packet.MESSAGE {
			return nil
		}
		return p.Payload[len("secret"):]
	}
	packetHook := (&engineio.Hooks{PacketWrite: func(context.Context, engineio.SessionInfo, engineio.PacketInfo) {}})
	for _, tc := range []struct {
		name     string
		limit    int
		redactor engineio.PayloadRedactor
		hooks    *engineio.Hooks // nil records the packets
		level    slog.Level
		preview  int
		calls    bool
	}{
		{name: "on", limit: 10, redactor: redactor, level: slog.LevelError, preview: 10, calls: true},
		{name: "clamped", limit: 1000, redactor: redactor, level: slog.LevelError, preview: 256, calls: true},
		{name: "trace only", limit: 10, redactor: redactor, hooks: &engineio.Hooks{}, level: logger.LevelTrace, preview: 10, calls: true},
		{name: "no redactor", limit: 10, level: logger.LevelTrace},
		{name: "limit 0", redactor: redactor, level: logger.LevelTrace},
		{name: "negative limit", limit: -1, redactor: redactor, level: logger.LevelTrace},
		{name: "no consumer", limit: 10, redactor: redactor, hooks: &engineio.Hooks{PingSent: func(context.Context, engineio.SessionInfo) {}}, level: slog.LevelDebug},
		{name: "consumer of written packets", limit: 10, redactor: redactor, hooks: packetHook, level: slog.LevelDebug, preview: -1, calls: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log hookLog
			hooks := tc.hooks
			if hooks == nil {
				hooks = log.hooks()
			}
			var mu sync.Mutex
			var called []engineio.Direction
			rec := logtest.NewRecorder()
			opts := &engineio.Options{Logger: slog.New(atLevel{rec, tc.level}), Hooks: hooks, PayloadPreviewBytes: tc.limit}
			if tc.redactor != nil {
				opts.PayloadRedactor = func(p engineio.PacketPayload) []byte {
					mu.Lock()
					called = append(called, p.Direction)
					mu.Unlock()
					return tc.redactor(p)
				}
			}
			srv := engineio.NewServer(opts)
			defer func() { _ = srv.Close() }()
			ts := httptest.NewServer(srv)
			defer ts.Close()
			ws := dialRaw(t, websocket.Default, ts.URL)
			defer func() { _ = ws.Close() }()
			conn, err := srv.Accept()
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, writeText(conn, secret))
			go func() { _ = send(ws, packet.MESSAGE, secret) }()
			_, _, err = conn.NextReader()
			require.NoError(t, err)

			mu.Lock()
			require.Equal(t, tc.calls, len(called) > 0)
			if tc.hooks == packetHook {
				require.NotContains(t, called, engineio.DirectionIn, "nobody gets the packets read")
			}
			mu.Unlock()
			if tc.preview < 0 {
				return
			}
			for _, c := range log.find("PacketRead", "PacketWrite") {
				require.Zero(t, c.room, "a hook that appends to the preview changes the payload")
				if c.p.Type == packet.MESSAGE {
					require.Equal(t, strings.Repeat("x", tc.preview), string(c.p.Preview))
					require.Equal(t, len(secret), c.p.Bytes)
				} else {
					require.Empty(t, c.p.Preview)
				}
			}
			records := rec.Find("engineio: packet")
			require.Equal(t, tc.level == logger.LevelTrace, len(records) > 0)
			for _, m := range records {
				if m["pkt_type"] == "message" && tc.preview > 0 {
					require.Equal(t, strings.Repeat("x", tc.preview), m["payload"])
				} else {
					require.NotContains(t, m, "payload")
				}
			}
		})
	}
}

// atLevel is a handler whose own level is level.
type atLevel struct {
	*logtest.Recorder
	level slog.Level
}

func (h atLevel) Enabled(_ context.Context, l slog.Level) bool { return l >= h.level }
func (h atLevel) WithAttrs(attrs []slog.Attr) slog.Handler {
	return atLevel{h.Recorder.WithAttrs(attrs).(*logtest.Recorder), h.level}
}

// TestRedactorPanic: a panic of the redactor is that of the goroutine with the packet. The hook
// and the record do not get the packet; the session goes on, with the redactor called for the
// packets after it.
func TestRedactorPanic(t *testing.T) {
	var log hookLog
	red := func(p engineio.PacketPayload) []byte {
		if string(p.Payload) == "bad" {
			panic("redactor")
		}
		return p.Payload
	}
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PayloadPreviewBytes: 16, PayloadRedactor: red, PingInterval: time.Hour})
	ws, err := f.dial(t, "", nil)
	require.NoError(t, err)
	conn := f.accept(t)
	require.PanicsWithValue(t, "redactor", func() { _ = writeText(conn, "bad") })
	require.NoError(t, writeText(conn, "good"))
	go func() { _, _ = send(ws, packet.MESSAGE, "bad"), send(ws, packet.MESSAGE, "good") }()
	require.PanicsWithValue(t, "redactor", func() { _, _, _ = conn.NextReader() })
	_, _, err = conn.NextReader()
	require.NoError(t, err)
	for _, name := range []string{"PacketWrite", "PacketRead"} {
		var got []string
		for _, c := range log.find(name) {
			if c.p.Type == packet.MESSAGE {
				got = append(got, string(c.p.Preview))
			}
		}
		require.Equal(t, []string{"good"}, got, name)
	}
	for _, m := range f.rec.Find("engineio: packet") {
		require.NotEqual(t, "bad", m["payload"])
	}
}

// TestNilHooks: a server without hooks, with empty ones and with only one of them serves the
// life of a session with an upgrade, and each hook alone gets its calls.
func TestNilHooks(t *testing.T) {
	var log hookLog
	full := log.hooks()
	for name, hooks := range map[string]*engineio.Hooks{
		"":                nil,
		"none":            {},
		"HandshakeStart":  {HandshakeStart: full.HandshakeStart},
		"HandshakeEnd":    {HandshakeEnd: full.HandshakeEnd},
		"RequestRejected": {RequestRejected: full.RequestRejected},
		"SessionOpen":     {SessionOpen: full.SessionOpen},
		"SessionClose":    {SessionClose: full.SessionClose},
		"UpgradeStart":    {UpgradeStart: full.UpgradeStart},
		"UpgradeEnd":      {UpgradeEnd: full.UpgradeEnd},
		"PacketRead":      {PacketRead: full.PacketRead},
		"PacketWrite":     {PacketWrite: full.PacketWrite},
		"PingSent":        {PingSent: full.PingSent},
		"PongReceived":    {PongReceived: full.PongReceived},
	} {
		t.Run(name, func(t *testing.T) {
			f := newGuardFixture(t, &engineio.Options{Hooks: hooks, PingInterval: 50 * time.Millisecond})
			conn := f.openPolling(t)
			go func() {
				for {
					if _, _, err := conn.NextReader(); err != nil {
						return
					}
				}
			}()
			ws, err := f.dial(t, conn.ID(), nil)
			require.NoError(t, err)
			upgradeTo(t, ws, conn)
			for pt := packet.NOOP; pt != packet.PING; {
				pt, _ = readPacket(t, ws)
			}
			writePacket(t, ws, packet.PONG, "")
			f.rec.Wait(t, "engineio: pong")
			_, err = f.dial(t, conn.ID(), nil)
			require.Error(t, err)
			require.NoError(t, conn.Close())
			if hooks != nil && name != "none" {
				log.wait(t, name, 1)
				for _, c := range log.find() {
					require.Equal(t, name, c.name)
				}
			}
			log.mu.Lock()
			log.calls = nil
			log.mu.Unlock()
		})
	}
}

// quietRequest runs f with logs off and previews configured but without a consumer.
func disabledPreview(tb testing.TB, hooks *engineio.Hooks) (engineio.Conn, func()) {
	srv := engineio.NewServer(&engineio.Options{
		Hooks: hooks, PayloadPreviewBytes: 256, PingInterval: time.Hour,
		PayloadRedactor: func(engineio.PacketPayload) []byte { panic("the redactor is called") },
		Logger:          slog.New(slog.NewTextHandler(nil, &slog.HandlerOptions{Level: slog.LevelError})),
		Transports:      []transport.Transport{appTransport{func(*http.Request) (transport.Conn, error) { return newAppConn(nil), nil }}},
	})
	srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=app", nil))
	conn, err := srv.Accept()
	if err != nil {
		tb.Fatal(err)
	}
	return conn, func() { _, _ = conn.Close(), srv.Close() }
}

// TestPreviewDisabledNoAlloc: while nobody observes the packets, a redactor and a limit alone
// cost no allocation for a packet and no call. The two that remain are those of a writer: the
// writer of the transport and that of the session.
func TestPreviewDisabledNoAlloc(t *testing.T) {
	message := []byte("a message")
	conn, closeAll := disabledPreview(t, nil)
	defer closeAll()
	write := func(conn engineio.Conn) func() {
		return func() {
			w, err := conn.NextWriter(frame.String)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = w.Write(message)
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	require.LessOrEqual(t, testing.AllocsPerRun(1000, write(conn)), 2.0)

	other, closeOther := disabledPreview(t, &engineio.Hooks{SessionClose: func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) {}})
	defer closeOther()
	require.LessOrEqual(t, testing.AllocsPerRun(1000, write(other)), 2.0)
}

// TestHookTexts: the errors, reasons and names that hooks get are at most 1024 bytes long, an
// error still matches, and a transport that the server does not have is not passed on.
func TestHookTexts(t *testing.T) {
	long := fmt.Errorf("%s: %w", strings.Repeat("é", 2000), errDenied)
	var log hookLog
	checks := func(*http.Request) (http.Header, error) { return nil, long }
	srv := engineio.NewServer(&engineio.Options{Hooks: log.hooks(), RequestChecker: checks, Logger: slog.New(slog.DiscardHandler)})
	r := httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling", nil)
	r.RemoteAddr = strings.Repeat("a", 3000)
	srv.ServeHTTP(httptest.NewRecorder(), r)
	srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport="+strings.Repeat("t", 3000), nil))
	ends := log.find("HandshakeEnd")
	require.Len(t, ends, 2)
	require.Len(t, ends[0].s.RemoteAddr, 1024)
	require.Empty(t, ends[1].s.Transport)
	for _, c := range []hookCall{ends[0], log.find("RequestRejected")[0]} {
		require.LessOrEqual(t, len(c.err.Error()), 1024)
		require.True(t, strings.HasSuffix(c.err.Error(), "é..."))
		require.ErrorIs(t, c.err, errDenied)
	}

	log = hookLog{}
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks()})
	require.NoError(t, f.openPolling(t).(engineio.Lifecycle).CloseWithReason(strings.Repeat("r", 3000)))
	require.Len(t, log.find("SessionClose")[0].result, 1024)
	require.Equal(t, "error", engineio.UpgradeResult(errors.New("not of a server")))
}
