package otelsocketio_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// pipes is a listener whose connections are in memory, so that a websocket client runs in a
// synctest bubble.
type pipes struct {
	conns  chan net.Conn
	closed chan struct{}
	close  func()
}

func newPipes() *pipes {
	p := &pipes{conns: make(chan net.Conn), closed: make(chan struct{})}
	p.close = sync.OnceFunc(func() { close(p.closed) })
	return p
}

func (p *pipes) Accept() (net.Conn, error) {
	select {
	case c := <-p.conns:
		return c, nil
	case <-p.closed:
		return nil, net.ErrClosed
	}
}
func (p *pipes) Close() error   { p.close(); return nil }
func (p *pipes) Addr() net.Addr { return &net.TCPAddr{} }

// live is a Socket.IO server with the bridge, and the clients of one test. It runs in a synctest
// bubble: times are exact, and settle returns when the server has nothing left to do.
type live struct {
	*fixture
	srv  *socketio.Server
	logs buffer
	ids  []string // each session ID or socket ID and its name in the expected spans, in turn
}

const pingInterval, pingTimeout = 25 * time.Second, 20 * time.Second

// newLive returns a server whose logger, with an attribute and a group of the application, writes
// every record to logs through the handler of the bridge.
func newLive(t *testing.T, app string) *live {
	l := &live{fixture: newFixture(t)}
	var err error
	l.srv, err = socketio.NewServer(socketio.Options{
		Logger: slog.New(otelsocketio.NewSlogHandler(slog.NewJSONHandler(&l.logs, &slog.HandlerOptions{Level: logger.LevelTrace}))).
			With("app", app).WithGroup("sio"),
		Hooks:  l.socket,
		Engine: engineio.Options{Hooks: l.engine, PingInterval: pingInterval, PingTimeout: pingTimeout},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.srv.Close() })
	n, err := l.srv.Namespace(context.Background(), "/chat")
	if err != nil {
		t.Fatal(err)
	}
	tracer := l.provider.Tracer("app")
	news := socketio.NewEvent[string]("news")
	confirm := socketio.NewAckEvent[string, bool]("confirm")
	if err := errors.Join(
		n.Use(socketio.Auth(func(_ context.Context, _ *socketio.Socket, auth struct{ Name string }) error {
			if auth.Name == "" {
				return errors.New("denied")
			}
			return nil
		})),
		socketio.NewAckEvent[string, int]("message").Handle(n, func(ctx context.Context, _ *socketio.Socket, text string) (int, error) {
			ctx, span := tracer.Start(ctx, "app.save")
			defer span.End()
			result, err := news.EmitTo(ctx, n.To(), text)
			return result.LocalRecipients, err
		}),
		socketio.NewEvent[string]("ask").Handle(n, func(ctx context.Context, s *socketio.Socket, text string) error {
			_, err := confirm.EmitWithAck(ctx, s, text)
			return err
		}),
		socketio.NewEvent[string]("fail").Handle(n, func(ctx context.Context, s *socketio.Socket, _ string) error {
			socketio.SetData(s, make(chan int)) // is no JSON, which Sockets logs
			_, err := n.Sockets(ctx)
			return errors.Join(err, errors.New("failed"))
		}),
	); err != nil {
		t.Fatal(err)
	}
	return l
}

func (l *live) settle() { l.t.Helper(); synctest.Wait() }

// request sends one request without a network and returns the status and the body of the answer.
func (l *live) request(method, sid, body string) (int, string) {
	r := httptest.NewRequest(method, "/socket.io/?EIO=4&transport=polling&sid="+sid, strings.NewReader(body))
	if sid == "" {
		r = httptest.NewRequest(method, "/socket.io/?EIO=4&transport=polling", nil)
		r.Header.Set("Traceparent", traceparent)
	}
	r.Header.Set("Content-Type", "text/plain;charset=UTF-8")
	rec := httptest.NewRecorder()
	l.srv.ServeHTTP(rec, r)
	return rec.Code, rec.Body.String()
}

// send posts packets, waits until the server has handled them and polls its answer when there
// must be one.
func (l *live) send(sid, packets string, answer bool) string {
	l.t.Helper()
	if code, body := l.request(http.MethodPost, sid, packets); code != http.StatusOK {
		l.t.Fatalf("POST of %s: %d %s", packets, code, body)
	}
	l.settle()
	if !answer {
		return ""
	}
	_, body := l.request(http.MethodGet, sid, "")
	l.settle()
	return body
}

// id reads the "sid" of an OPEN packet or of the answer to a CONNECT and gives it a name.
func (l *live) id(name, packet string) string {
	l.t.Helper()
	var v struct{ SID string }
	at := strings.IndexByte(packet, '{')
	if at < 0 || json.Unmarshal([]byte(packet[at:]), &v) != nil || v.SID == "" {
		l.t.Fatalf("no sid in %q", packet)
	}
	l.ids = append(l.ids, v.SID, name)
	return v.SID
}

func (l *live) open(name string) (sid string) {
	l.t.Helper()
	_, body := l.request(http.MethodGet, "", "")
	l.settle()
	return l.id(name, body)
}

// expect fails unless the server answers packets with want.
func (l *live) expect(sid, packets, want string) {
	l.t.Helper()
	if got := l.send(sid, packets, true); got != want {
		l.t.Errorf("%s is answered with %q, want %q", packets, got, want)
	}
}

// drive has one client that is refused, one that uses every operation of the server and then
// loses its websocket connection, and one that disappears without a word.
func (l *live) drive() {
	l.t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=3&transport=polling", nil)
	l.srv.ServeHTTP(httptest.NewRecorder(), r)

	sid := l.open("S1")
	l.expect(sid, `40/none,`, `44/none,{"message":"Invalid namespace"}`)
	l.expect(sid, `40/chat,{}`, `44/chat,{"message":"denied"}`)
	l.id("C1", l.send(sid, `40/chat,{"name":"alice"}`, true))
	l.expect(sid, `42/chat,7["message","hi"]`, `42/chat,["news","hi"]`+"\x1e"+`43/chat,7[null,1]`)
	l.expect(sid, `42/chat,["ask","sure?"]`, `42/chat,0["confirm","sure?"]`)
	l.send(sid, `43/chat,0[null,true]`, false)
	l.send(sid, `42/chat,["fail","x"]`, false)
	l.send(sid, `42/chat,["message",5]`, false)
	l.send(sid, `42/chat,["nobody"]`, false)

	lis := newPipes()
	web := &http.Server{Handler: l.srv}
	go func() { _ = web.Serve(lis) }()
	var peer net.Conn
	conn := upgrade(l.t, &websocket.Transport{NetDial: func(string, string) (net.Conn, error) {
		near, far := net.Pipe()
		lis.conns <- far
		peer = near
		return near, nil
	}}, "http://server", sid)
	_, p, body, err := conn.NextReader() // the clock of the bubble goes on to the PING
	if err != nil || p != packet.PING {
		l.t.Fatalf("instead of a PING: %v %v", p, err)
	}
	_ = body.Close()
	time.Sleep(time.Second)
	write(l.t, conn, packet.PONG, "")
	l.settle()
	_ = peer.Close() // the connection is lost, without a close frame
	l.settle()
	_ = web.Close()

	gone := l.open("S2")
	l.id("C2", l.send(gone, `40/chat,{"name":"bob"}`, true))
	time.Sleep(pingInterval + pingTimeout)
	l.settle()
	if n := l.srv.Count(); n != 0 {
		l.t.Errorf("%d open sessions", n)
	}
}

var unstable = regexp.MustCompile(`socket_id=[\w-]{20}|json: .*?([)] | event=)|(packet\.size .*)/\d+$`)

// named returns lines with the names that id gave instead of the IDs, without the ID of a refused
// socket, the words of encoding/json and the sum of the sizes of the packets.
func (l *live) named(lines []string) []string {
	r := strings.NewReplacer(l.ids...)
	for i := range lines {
		lines[i] = unstable.ReplaceAllString(r.Replace(lines[i]), "$1$2")
	}
	return lines
}

// TestLiveServer compares what the bridge reports of a server that runs the operations of
// drive: the spans with their parents and links, and the instruments, whose gauges are zero
// again when the last client is gone.
func TestLiveServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLive(t, "chat")
		l.drive()
		compare(t, l.named(l.ended()), []string{
			"engineio.handshake: server parent=none Error(bad_transport) {error=bad_transport http.request.method=GET remote_addr=192.0.2.1:1234 result=bad_transport transport=polling}",
			"engineio.handshake: server parent=b7ad6b7169203331 {http.request.method=GET remote_addr=192.0.2.1:1234 result=ok sid=S1 transport=polling}",
			"socketio.connect /none: server parent=none link=engineio.handshake Error(Invalid namespace) {error=Invalid namespace nsp=/none sid=S1}",
			"socketio.connect /chat: server parent=none link=engineio.handshake Error(denied) {error=denied nsp=/chat sid=S1 }",
			"socketio.connect /chat: server parent=none link=engineio.handshake {nsp=/chat sid=S1 socket_id=C1}",
			"socketio.broadcast /chat news: producer parent=app.save {event=news except.count=0 local=false nsp=/chat published=false recipients=1 rooms.count=0}",
			"app.save: internal parent=socketio.event /chat message {}",
			"socketio.event /chat message: consumer parent=none link=engineio.handshake {ack_id=7 event=message handler_found=true nsp=/chat result=ok sid=S1 socket_id=C1}",
			"socketio.emit /chat confirm: producer parent=socketio.event /chat ask {ack_id=0 event=confirm nsp=/chat result=ok sid=S1 socket_id=C1}",
			"socketio.event /chat ask: consumer parent=none link=engineio.handshake {event=ask handler_found=true nsp=/chat result=ok sid=S1 socket_id=C1}",
			"socketio.event /chat fail: consumer parent=none link=engineio.handshake Error(failed) {error=failed event=fail handler_found=true nsp=/chat result=error sid=S1 socket_id=C1}",
			`socketio.event /chat message: consumer parent=none link=engineio.handshake Error(socketio: the payload of the event "message": parser: invalid Socket.IO packet: ) {error=socketio: the payload of the event "message": parser: invalid Socket.IO packet:  event=message handler_found=true nsp=/chat result=decode_error sid=S1 socket_id=C1}`,
			`socketio.event /chat nobody: consumer parent=none link=engineio.handshake Error(socketio: no handler for the event "nobody") {error=socketio: no handler for the event "nobody" event=nobody handler_found=false nsp=/chat result=no_handler sid=S1 socket_id=C1}`,
			"engineio.upgrade: internal parent=none link=engineio.handshake {from=polling sid=S1 to=websocket}",
			"engineio.handshake: server parent=b7ad6b7169203331 {http.request.method=GET remote_addr=192.0.2.1:1234 result=ok sid=S2 transport=polling}",
			"socketio.connect /chat: server parent=none link=engineio.handshake {nsp=/chat sid=S2 socket_id=C2}",
		})
		compare(t, l.named(l.series()), []string{
			"histogram engineio.handshake.duration s {result=ok transport=polling} 2/0.000",
			"histogram engineio.handshake.duration s {result=bad_transport transport=polling} 1/0.000",
			"counter engineio.handshakes {result=bad_transport transport=polling} 1",
			"counter engineio.handshakes {result=ok transport=polling} 2",
			"histogram engineio.packet.size By {direction=in transport=websocket} 3",
			"histogram engineio.packet.size By {direction=out transport=polling} 9",
			"histogram engineio.packet.size By {direction=in transport=polling} 10",
			"histogram engineio.packet.size By {direction=out transport=websocket} 2",
			"counter engineio.packets {direction=in transport=polling type=message} 10",
			"counter engineio.packets {direction=in transport=websocket type=pong} 1",
			"counter engineio.packets {direction=out transport=polling type=open} 2",
			"counter engineio.packets {direction=out transport=websocket type=ping} 1",
			"counter engineio.packets {direction=out transport=polling type=message} 7",
			"counter engineio.packets {direction=in transport=websocket type=upgrade} 1",
			"counter engineio.packets {direction=out transport=websocket type=pong} 1",
			"counter engineio.packets {direction=in transport=websocket type=ping} 1",
			"histogram engineio.ping.rtt s {transport=websocket} 1/1.000",
			"histogram engineio.session.duration s {reason=ping timeout transport=polling} 1/45.000",
			"histogram engineio.session.duration s {reason=transport close transport=websocket} 1/26.000",
			"updown engineio.sessions {transport=websocket} 0",
			"updown engineio.sessions {transport=polling} 0",
			"counter engineio.upgrades {from=polling result=ok to=websocket} 1",
			"histogram socketio.ack.rtt s {event=confirm nsp=/chat result=ok} 1/0.000",
			"updown socketio.acks.pending {nsp=/chat} 0",
			"histogram socketio.broadcast.recipients {socket} {nsp=/chat} 1/1",
			"counter socketio.broadcasts {local=false nsp=/chat} 1",
			"counter socketio.connects {nsp=/chat result=ok} 2",
			"counter socketio.connects {nsp=_unknown result=unknown_namespace} 1",
			"counter socketio.connects {nsp=/chat result=error} 1",
			"histogram socketio.event.duration s {event=fail nsp=/chat} 1/0.000",
			"histogram socketio.event.duration s {event=_unknown nsp=/chat} 1/0.000",
			"histogram socketio.event.duration s {event=message nsp=/chat} 2/0.000",
			"histogram socketio.event.duration s {event=ask nsp=/chat} 1/0.000",
			"counter socketio.events.received {event=ask nsp=/chat result=ok} 1",
			"counter socketio.events.received {event=_unknown nsp=/chat result=no_handler} 1",
			"counter socketio.events.received {event=fail nsp=/chat result=error} 1",
			"counter socketio.events.received {event=message nsp=/chat result=decode_error} 1",
			"counter socketio.events.received {event=message nsp=/chat result=ok} 1",
			"counter socketio.events.sent {event=news nsp=/chat} 1",
			"counter socketio.events.sent {event=confirm nsp=/chat} 1",
			"histogram socketio.socket.duration s {nsp=/chat reason=ping timeout} 1/45.000",
			"histogram socketio.socket.duration s {nsp=/chat reason=transport close} 1/26.000",
			"updown socketio.sockets {nsp=/chat} 0",
		})
	})
}

// TestInstanceLoggerOTel runs two servers of one process, each with a handler of its own inside
// NewSlogHandler. Every record reaches the handler of its server only, with the attribute and the
// group of the application, and has the trace and the span ID of the operation that wrote it.
func TestInstanceLoggerOTel(t *testing.T) {
	var global buffer
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	defer func() { slog.SetDefault(previous); log.SetOutput(output); log.SetFlags(flags) }()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&global, &slog.HandlerOptions{Level: logger.LevelTrace})))

	synctest.Test(t, func(t *testing.T) {
		servers := map[string]*live{"one": newLive(t, "one"), "two": newLive(t, "two")}
		for _, l := range servers {
			l.drive()
		}
		for name, l := range servers {
			spans := map[[2]any]string{} // the names of the spans of this server
			for _, s := range l.spans.Ended() {
				spans[[2]any{s.SpanContext().TraceID().String(), s.SpanContext().SpanID().String()}] = s.Name()
			}
			var got []string // each message with the operations whose span its records have
			for _, r := range records(t, &l.logs.buf) {
				attrs, _ := r["sio"].(map[string]any)
				if sid, _ := attrs["sid"].(string); r["app"] != name || sid != "" && !slices.Contains(l.ids, sid) {
					t.Errorf("%s has the record %v", name, r)
				}
				span := spans[[2]any{r["trace_id"], r["span_id"]}]
				operation, object, _ := strings.Cut(span, " ")
				if event, ok := attrs["event"].(string); ok && !strings.HasSuffix(object, " "+event) {
					t.Errorf("a record of %q has the span of %q", event, span)
				}
				if line := fmt.Sprintf("%v: %s", r["msg"], operation); !slices.Contains(got, line) {
					got = append(got, line)
				}
			}
			compare(t, got, []string{
				"engineio: handshake start: engineio.handshake",
				"engineio: request rejected: engineio.handshake",
				"engineio: handshake end: engineio.handshake",
				"engineio: packet: engineio.handshake",
				"engineio: session open: engineio.handshake",
				"socketio: unhandled error: engineio.handshake",
				"socketio: namespace connect start: socketio.connect",
				"socketio: namespace connect: socketio.connect",
				"socketio: event start: socketio.event",
				"socketio: broadcast start: socketio.broadcast",
				"socketio: message queued: socketio.broadcast",
				"socketio: broadcast: socketio.broadcast",
				"socketio: ack: socketio.event",
				"socketio: event: socketio.event",
				"socketio: emit: socketio.emit",
				"socketio: message queued: socketio.emit",
				"socketio: ack: socketio.emit",
				"socketio: handler error: socketio.event",
				"socketio: unhandled error: socketio.event",
				"engineio: upgrade start: engineio.upgrade",
				"engineio: upgrade end: engineio.upgrade",
				"engineio: upgrade noop failed: engineio.handshake",
				"engineio: ping: engineio.handshake",
				"engineio: pong: engineio.handshake",
				"engineio: session close: engineio.handshake",
				"socketio: disconnect: engineio.handshake",
			})
		}
	})
	if global.buf.Len() > 0 {
		t.Errorf("records of the default logger: %s", &global.buf)
	}
}
