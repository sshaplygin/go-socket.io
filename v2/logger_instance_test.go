package socketio

import (
	"context"
	"errors"
	"io"
	"log"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// sink is a slog.Handler of an application. It keeps the records of every layer from its level
// on, each as its message ("msg") and its attributes, whose keys begin with their groups.
type sink struct {
	level slog.Level
	group string // with a dot at its end
	attrs map[string]string
	kept  *sinkRecords
}

type sinkRecords struct {
	mu  sync.Mutex
	all []map[string]string
}

func newSink(level slog.Level) sink { return sink{level: level, kept: &sinkRecords{}} }

func (s sink) Enabled(_ context.Context, l slog.Level) bool { return l >= s.level }

func (s sink) Handle(_ context.Context, rec slog.Record) error {
	m := map[string]string{"msg": rec.Message}
	maps.Copy(m, s.attrs)
	rec.Attrs(func(a slog.Attr) bool { m[s.group+a.Key] = a.Value.String(); return true })
	s.kept.mu.Lock()
	defer s.kept.mu.Unlock()
	s.kept.all = append(s.kept.all, m)
	return nil
}

func (s sink) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := maps.Clone(s.attrs)
	if next == nil {
		next = map[string]string{}
	}
	for _, a := range attrs {
		next[s.group+a.Key] = a.Value.String()
	}
	s.attrs = next
	return s
}

func (s sink) WithGroup(name string) slog.Handler {
	s.group += name + "."
	return s
}

func (s sink) records() []map[string]string {
	s.kept.mu.Lock()
	defer s.kept.mu.Unlock()
	return slices.Clone(s.kept.all)
}

// find returns the records of message with the attributes attrs, given as key and value in turn.
func (s sink) find(message string, attrs ...string) (found []map[string]string) {
	for _, m := range s.records() {
		if m["msg"] != message {
			continue
		}
		equal := true
		for i := 0; i < len(attrs); i += 2 {
			equal = equal && m[attrs[i]] == attrs[i+1]
		}
		if equal {
			found = append(found, m)
		}
	}
	return found
}

func (s sink) wait(t *testing.T, message string, attrs ...string) {
	t.Helper()
	require.Eventually(t, func() bool { return len(s.find(message, attrs...)) > 0 }, waitFor, time.Millisecond,
		"no %q %v in %v", message, attrs, s)
}

// quiesce waits until no goroutine runs code of the library, which can still have a record to
// write. A test calls it when it has closed what it started.
func quiesce(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return len(moduleGoroutines()) == 0 }, waitFor, time.Millisecond,
		"goroutines of the library remain")
}

// ownLogging makes the default logger, which the clients of earlier tests write to, and
// logger.Level those of this test until it ends. Not for parallel tests.
func ownLogging(t *testing.T, h slog.Handler) {
	t.Helper()
	quiesce(t)
	level := logger.Level.Level()
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		logger.Level.Set(level)
		slog.SetDefault(previous)
		log.SetOutput(output)
		log.SetFlags(flags)
	})
	logger.Level.Set(logger.LevelUnset)
	slog.SetDefault(slog.New(h))
}

// Sink, OwnLogging and Quiesce are for package socketio_test, which can import package client.
type Sink struct{ sink }

func NewSink(level slog.Level) Sink { return Sink{newSink(level)} }

func (s Sink) Records() []map[string]string { return s.records() }
func (s Sink) Find(message string, attrs ...string) []map[string]string {
	return s.find(message, attrs...)
}
func (s Sink) Wait(t *testing.T, message string, attrs ...string) {
	t.Helper()
	s.wait(t, message, attrs...)
}

func OwnLogging(t *testing.T, h slog.Handler) { t.Helper(); ownLogging(t, h) }
func Quiesce(t *testing.T)                    { t.Helper(); quiesce(t) }

// loggingAdapter creates the in-memory adapter and writes a record as an adapter does.
func loggingAdapter(ctx context.Context, n *Namespace) (Adapter, error) {
	n.Logger().Debug("adapter: created", "nsp", n.Name())
	return memoryAdapterFactory(ctx, n)
}

// upgrade opens a websocket connection for the session of p and moves the session to it.
func (p *poller) upgrade(f *fixture) (send func(pt packet.Type, data string)) {
	p.t.Helper()
	ws := p.websocket(f)
	send = func(pt packet.Type, data string) {
		p.t.Helper()
		w, err := ws.NextWriter(frame.String, pt)
		require.NoError(p.t, err)
		_, err = io.WriteString(w, data)
		require.NoError(p.t, err)
		require.NoError(p.t, w.Close())
	}
	send(packet.PING, "probe")
	_, pt, r, err := ws.NextReader()
	require.NoError(p.t, err)
	require.Equal(p.t, packet.PONG, pt)
	require.NoError(p.t, r.Close())
	send(packet.UPGRADE, "")
	return send
}

func (p *poller) websocket(f *fixture) transport.Conn {
	p.t.Helper()
	u, err := url.Parse(f.url + "?EIO=4&transport=websocket&sid=" + p.sid)
	require.NoError(p.t, err)
	ws, err := websocket.Default.Dial(u, nil)
	require.NoError(p.t, err)
	p.t.Cleanup(func() { _ = ws.Close() })
	return ws
}

// TestInstanceLogger runs two servers and two Engine.IO clients of one process that share their
// transports, each with a logger of its own, and makes the same failures with one after another.
// The records of an instance reach only its logger, none reaches slog.Default, and the options
// and the shared transports stay as they were.
func TestInstanceLogger(t *testing.T) {
	global := newSink(logger.LevelTrace)
	ownLogging(t, global)

	shared := []transport.Transport{&polling.Transport{Client: &http.Client{}}, &websocket.Transport{}}
	pollingBefore, websocketBefore := *shared[0].(*polling.Transport), *shared[1].(*websocket.Transport)
	pollingDefault, websocketDefault := *polling.Default, *websocket.Default

	names := []string{"server 1", "server 2", "client 1", "client 2"}
	sinks := map[string]sink{}
	for _, name := range names {
		sinks[name] = newSink(logger.LevelTrace)
	}
	// got waits for a record of the instance name. All instances of a kind have the same
	// failures, so a record that went to another logger is missing in one or too many in the
	// other in the check at the end.
	type expected struct {
		name, message string
		attrs         []string
	}
	var records []expected
	got := func(t *testing.T, name, message string, attrs ...string) {
		t.Helper()
		sinks[name].wait(t, message, attrs...)
		records = append(records, expected{name, message, attrs})
	}
	owner := map[string]string{} // the server of a session

	type instance struct {
		*fixture
		malformed atomic.Bool // answer the polls of a client with no Engine.IO payload
		stop      func()
	}
	servers := map[string]*instance{}
	for _, name := range names[:2] {
		opts := Options{
			Logger:  slog.New(sinks[name]),
			Adapter: loggingAdapter,
			// Not used beside the logger of the Socket.IO server.
			Engine: engineio.Options{Logger: slog.New(global), Transports: shared},
		}
		before := opts.Engine
		before.Transports = slices.Clone(shared)
		srv, err := NewServer(opts)
		require.NoError(t, err)
		in := &instance{fixture: &fixture{t: t, srv: srv}}
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if in.malformed.Load() && r.Method == http.MethodGet && r.Header.Get("X-Client") != "" {
				w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
				_, _ = io.WriteString(w, "9")
				return
			}
			srv.ServeHTTP(w, r)
		}))
		in.url = ts.URL + "/socket.io/"
		in.stop = sync.OnceFunc(func() {
			_ = srv.Close()
			ts.CloseClientConnections()
			ts.Close()
		})
		t.Cleanup(in.stop)
		servers[name] = in
		require.True(t, reflect.DeepEqual(before, opts.Engine), "NewServer changed the options")
	}

	for _, name := range names[:2] {
		f := servers[name]
		open := func(t *testing.T) *poller {
			t.Helper()
			p := f.poller()
			p.t = t
			owner[p.sid] = name
			return p
		}
		connect := func(t *testing.T) *poller {
			t.Helper()
			p := open(t)
			require.Equal(t, http.StatusOK, p.post("40"))
			require.Contains(t, p.poll()[0], `40{"sid":`)
			return p
		}
		t.Run(name, func(t *testing.T) {
			t.Run("adapter", func(t *testing.T) {
				n := f.namespace("/")
				require.NoError(t, NewEvent[string]("fail").Handle(n, func(context.Context, *Socket, string) error {
					return errors.New("failed")
				}))
				got(t, name, "adapter: created", "nsp", "/")
				n.Logger().Debug("adapter: later")
				got(t, name, "adapter: later")
			})
			t.Run("rejected handshake", func(t *testing.T) {
				resp, err := http.Get(f.url + "?EIO=3&transport=polling")
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				got(t, name, "engineio: request rejected", "reason", "bad eio")
			})
			t.Run("events", func(t *testing.T) {
				p := connect(t)
				require.Equal(t, http.StatusOK, p.post(`42["fail","x"]`, `42["unknown"]`))
				got(t, name, "socketio: handler error", "sid", p.sid, "event", "fail")
				got(t, name, "socketio: unhandled error", "sid", p.sid, "nsp", "/")
			})
			t.Run("malformed poll", func(t *testing.T) {
				p := connect(t)
				require.Equal(t, http.StatusBadRequest, p.post("9"))
				got(t, name, "engineio: post payload failed")
				got(t, name, "engineio: session close", "sid", p.sid, "reason", "transport error")
			})
			t.Run("malformed packet", func(t *testing.T) {
				p := open(t)
				p.post("49")
				got(t, name, "socketio: unhandled error", "sid", p.sid)
				got(t, name, "engineio: session close", "sid", p.sid, "reason", reasonParseError)
			})
			t.Run("failed upgrade", func(t *testing.T) {
				p := open(t)
				require.NoError(t, p.websocket(f.fixture).Close())
				got(t, name, "engineio: upgrade probe failed", "sid", p.sid)
			})
			t.Run("upgrade and disconnect", func(t *testing.T) {
				p := connect(t)
				send := p.upgrade(f.fixture)
				got(t, name, "engineio: upgrade end", "sid", p.sid, "to", "websocket")
				send(packet.MESSAGE, `2["fail","x"]`)
				got(t, name, "socketio: handler error", "sid", p.sid)
				send(packet.MESSAGE, "1")
				send(packet.MESSAGE, `2["fail","x"]`)
				got(t, name, "socketio: packet dropped", "sid", p.sid)
				send(packet.CLOSE, "")
				got(t, name, "engineio: session close", "sid", p.sid, "transport", "websocket", "reason", reasonTransportClose)
			})
		})
	}

	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusInternalServerError)
	}))
	defer down.Close()
	for i, name := range names[2:] {
		f := servers[names[i]]
		d := &client.Dialer{Logger: slog.New(sinks[name]), Transports: shared[:1]}
		before := *d
		t.Run(name, func(t *testing.T) {
			t.Run("invalid URL", func(t *testing.T) {
				_, err := d.Dial("http://[::1", nil)
				require.Error(t, err)
				got(t, name, "engineio: parse url failed")
			})
			t.Run("failed dial", func(t *testing.T) {
				_, err := d.Dial(down.URL, nil)
				require.Error(t, err)
				got(t, name, "engineio: transport dial failed", "transport", "polling")
				got(t, name, "engineio: get request failed")
			})
			t.Run("malformed poll", func(t *testing.T) {
				conn, err := d.Dial(f.url, http.Header{"X-Client": {name}})
				require.NoError(t, err)
				defer func() { _ = conn.Close() }()
				owner[conn.ID()] = names[i]
				p := &peer{t: t, conn: conn, packets: make(chan parser.Packet, 1)}
				go p.read()
				f.malformed.Store(true) // of the polls after the one that waits for the answer
				p.send("0")
				if first := p.next(); first != "closed" { // no poll was waiting yet
					ackedID(t, "0", first)
					require.Equal(t, "closed", p.next())
				}
				got(t, name, "engineio: get response unusable")
			})
		})
		require.True(t, reflect.DeepEqual(before, *d), "Dial changed the dialer")
	}

	for _, f := range servers {
		f.stop()
	}
	quiesce(t) // every record is written
	require.Empty(t, global.records(), "records of slog.Default or of Options.Engine.Logger")
	for _, r := range records {
		require.Len(t, sinks[r.name].find(r.message, r.attrs...), 1, "%q %v of %s", r.message, r.attrs, r.name)
		for other, s := range sinks {
			if other[:6] != r.name[:6] { // a client and a server have no message in common
				require.Empty(t, s.find(r.message), "%q of %s in %s", r.message, r.name, other)
			}
		}
	}
	for name, s := range sinks {
		for _, m := range s.records() {
			if sid := m["sid"]; sid != "" {
				require.Equal(t, name, owner[sid], "%v", m)
			}
		}
	}
	require.True(t, reflect.DeepEqual(pollingBefore, *shared[0].(*polling.Transport)))
	require.True(t, reflect.DeepEqual(websocketBefore, *shared[1].(*websocket.Transport)))
	require.True(t, reflect.DeepEqual(pollingDefault, *polling.Default))
	require.True(t, reflect.DeepEqual(websocketDefault, *websocket.Default))
}

// TestInstanceLoggerPrecedence: the records of the root, of Engine.IO and of Namespace.Logger go
// to Options.Logger, else to Options.Engine.Logger, else to the slog.Default of the time of the
// record, also when slog.SetDefault comes after the session has opened.
func TestInstanceLoggerPrecedence(t *testing.T) {
	for _, tt := range []struct {
		name         string
		root, engine bool
		want         string
	}{
		{"both", true, true, "root"},
		{"root", true, false, "root"},
		{"engine", false, true, "engine"},
		{"none", false, false, "later default"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sinks := map[string]sink{}
			for _, name := range []string{"root", "engine", "default", "later default"} {
				sinks[name] = newSink(logger.LevelTrace)
			}
			ownLogging(t, sinks["default"])
			var opts Options
			if tt.root {
				opts.Logger = slog.New(sinks["root"])
			}
			if tt.engine {
				opts.Engine.Logger = slog.New(sinks["engine"])
			}
			srv, err := NewServer(opts)
			require.NoError(t, err)
			defer func() { _ = srv.Close() }()
			n, err := srv.Namespace(bg, "/")
			require.NoError(t, err)
			w := OpenWire(t, srv)
			w.Join("")

			slog.SetDefault(slog.New(sinks["later default"]))
			srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=3", nil))
			n.Logger().Debug("adapter: used")
			w.Send(`42/free,["event"]`)
			sinks[tt.want].wait(t, "socketio: packet dropped")
			require.NoError(t, srv.Close())
			quiesce(t)

			for _, message := range []string{
				"engineio: request rejected", "adapter: used", "socketio: packet dropped", "engineio: session close",
			} {
				for name, s := range sinks {
					want := 0
					if name == tt.want {
						want = 1
					}
					require.Len(t, s.find(message), want, "%q in %s", message, name)
				}
			}
			for name, s := range sinks { // the default had the earlier records of the last case
				if name != tt.want && (tt.want != "later default" || name != "default") {
					require.Empty(t, s.records(), name)
				}
			}
		})
	}
	require.Nil(t, (&Namespace{}).Logger(), "a namespace without a server")
}

// TestInstanceLoggerHandler: in each layer the logger of a server keeps its attributes and
// groups, and the level of its handler decides alone for that server, until logger.Level does for
// all servers.
func TestInstanceLoggerHandler(t *testing.T) {
	const rejected, used, dropped, unhandled = "engineio: request rejected", "adapter: used", // WARN, DEBUG
		"socketio: packet dropped", "socketio: unhandled error" // DEBUG, WARN
	every, warnings := []string{rejected, used, dropped, unhandled}, []string{rejected, unhandled}

	for _, tt := range []struct {
		name        string
		override    slog.Level
		debug, warn []string // the messages of the servers whose handlers have these levels
	}{
		{"handler", logger.LevelUnset, every, warnings},
		{"common debug", slog.LevelDebug, every, every},
		{"common error", slog.LevelError, nil, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			global := newSink(logger.LevelTrace)
			ownLogging(t, global)
			logger.Level.Set(tt.override)

			run := func(level slog.Level) (stop func(), messages func() []string) {
				s := newSink(level)
				srv, err := NewServer(Options{Logger: slog.New(s).With("app", "chat").WithGroup("sio")})
				require.NoError(t, err)
				n, err := srv.Namespace(bg, "/")
				require.NoError(t, err)
				srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=3", nil))
				n.Logger().Debug(used, "nsp", "/")
				w := OpenWire(t, srv)
				w.Join("")
				w.Send(`42/free,["event"]`)
				w.Request(http.MethodPost, "49") // ends the session
				require.Eventually(t, func() bool { return srv.Count() == 0 }, waitFor, time.Millisecond)
				return func() { require.NoError(t, srv.Close()) }, func() (messages []string) {
					for _, m := range s.records() {
						require.Equal(t, "chat", m["app"], "%v", m)
						for key := range m {
							require.True(t, key == "msg" || key == "app" || strings.HasPrefix(key, "sio."), "%v", m)
						}
						if slices.Contains(every, m["msg"]) {
							messages = append(messages, m["msg"])
						}
					}
					return messages
				}
			}
			stopDebug, debug := run(slog.LevelDebug)
			stopWarn, warn := run(slog.LevelWarn)
			stopDebug()
			stopWarn()
			quiesce(t) // every record is written
			require.Equal(t, tt.debug, debug())
			require.Equal(t, tt.warn, warn())
			require.Empty(t, global.records())
		})
	}
}
