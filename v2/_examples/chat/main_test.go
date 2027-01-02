package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/event"
	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/server"
)

// bounded returns a context whose deadline is only how long a failed test waits.
func bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// start runs the whole server of the program and returns its address. Its end is the end of the program:
// first the Socket.IO server and then the telemetry.
func start(ctx context.Context, t *testing.T) string {
	t.Helper()
	telemetry, err := server.NewTelemetry(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srv, handler, err := newServer(ctx, server.NewLogger(t.Output()), telemetry)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(handler)
	t.Cleanup(func() {
		end, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := errors.Join(srv.Shutdown(end), telemetry.Shutdown(end)); err != nil {
			t.Errorf("shutdown: %v", err)
		}
		ts.Close()
	})
	return ts.URL
}

// peer is a Go client with the events that it got, in their order.
type peer struct {
	t   *testing.T
	ctx context.Context
	*client.Client
	events chan any
}

func newPeer(ctx context.Context, t *testing.T, addr string, opts ...client.Option) *peer {
	t.Helper()
	cl, err := client.New(addr, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	p := &peer{t, ctx, cl, make(chan any, 1024)}
	cl.OnError(func(_ context.Context, _ *client.Client, err error) { p.events <- err })
	return p
}

// keep makes p keep the events of e.
func keep[T any](p *peer, e socketio.Event[T]) {
	p.t.Helper()
	if err := e.HandleClient(p, func(_ context.Context, _ socketio.Endpoint, v T) error {
		p.events <- v
		return nil
	}); err != nil {
		p.t.Fatal(err)
	}
}

// next returns the next event of p, which has to have the payload T.
func next[T any](p *peer) T {
	p.t.Helper()
	select {
	case got := <-p.events:
		v, ok := got.(T)
		if !ok {
			p.t.Fatalf("got %T %+v, want a %T", got, got, v)
		}
		return v
	case <-p.ctx.Done():
		p.t.Fatalf("no %T", *new(T))
		panic("unreachable")
	}
}

// ask sends an event and returns the answer.
func ask[T, R any](p *peer, e socketio.AckEvent[T, R], v T) R {
	p.t.Helper()
	r, err := e.EmitWithAck(p.ctx, p, v)
	if err != nil {
		p.t.Fatalf("%s: %v", e.Name(), err)
	}
	return r
}

// refused sends an event, which the server has to refuse with code.
func refused[T, R any](p *peer, e socketio.AckEvent[T, R], v T, code string) {
	p.t.Helper()
	_, err := e.EmitWithAck(p.ctx, p, v)
	var refusal *socketio.AckError
	if !errors.As(err, &refusal) || refusal.Code != code {
		p.t.Errorf("%s %+v: %v, want the code %s", e.Name(), v, err, code)
	}
}

func auth(t *testing.T, nickname string) client.Option {
	t.Helper()
	data, err := json.Marshal(event.Credentials{Nickname: nickname})
	if err != nil {
		t.Fatal(err)
	}
	return client.WithAuth(data)
}

// enter connects a user to /chat.
func enter(ctx context.Context, t *testing.T, url, nickname string) (*peer, event.User) {
	t.Helper()
	p := newPeer(ctx, t, url+event.Namespace, auth(t, nickname))
	keep(p, event.History)
	keep(p, event.Presence)
	keep(p, event.Delivered)
	keep(p, event.Whispered)
	keep(p, event.Typing)
	if err := p.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	return p, event.User{ID: p.ID(), Nickname: nickname}
}

func equal(t *testing.T, got, want any) {
	t.Helper()
	g, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	w, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(g, w) {
		t.Errorf("got %s\nwant %s", g, w)
	}
}

type received struct {
	mu   sync.Mutex
	body bytes.Buffer
}

func (r *received) ServeHTTP(_ http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, _ = io.Copy(&r.body, req.Body)
}

// TestChat runs the chat of two users, and a third one who is in another room.
func TestChat(t *testing.T) {
	var spans received
	collector := httptest.NewServer(&spans)
	t.Cleanup(func() { // after the end of the server, which sends the last spans
		collector.Close()
		for _, want := range []string{"socketio.event /chat message", "go-socket.io-chat"} {
			if !bytes.Contains(spans.body.Bytes(), []byte(want)) {
				t.Errorf("the collector has no %q", want)
			}
		}
	})
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	ctx := bounded(t)
	url := start(ctx, t)
	png := []byte("\x89PNG\r\n\x1a\n\x00\xff data")

	alice, a := enter(ctx, t, url, "alice")
	ask(alice, event.Join, "lobby")
	equal(t, next[event.RoomHistory](alice), event.RoomHistory{Room: "lobby", Members: []event.User{a}, Messages: []event.Delivery{}})
	first := ask(alice, event.Message, event.Post{Room: "lobby", Text: "first", Image: &event.Image{Name: "dot.png", Type: "text/html", Data: png}})
	if first.ID == "" || first.Time.IsZero() {
		t.Errorf("the receipt is %+v", first)
	}

	// Bob gets the messages and the members of the room when he joins it, and alice hears of him.
	bob, b := enter(ctx, t, url, "bob")
	ask(bob, event.Join, "lobby")
	ask(bob, event.Join, "lobby") // has no effect
	equal(t, next[event.RoomHistory](bob), event.RoomHistory{Room: "lobby", Members: []event.User{a, b}, Messages: []event.Delivery{{
		ID: first.ID, Time: first.Time, Room: "lobby", From: a, Text: "first", Image: &event.Image{Name: "dot.png", Type: "image/png", Size: len(png)},
	}}})
	equal(t, next[event.RoomPresence](alice), event.RoomPresence{Room: "lobby", User: b, Online: true})
	carol, c := enter(ctx, t, url, "carol")
	ask(carol, event.Join, "other")
	equal(t, next[event.RoomHistory](carol), event.RoomHistory{Room: "other", Members: []event.User{c}, Messages: []event.Delivery{}})

	// The next event of each of them shows that the author gets no copy, nor carol one of another room.
	if err := event.SetTyping.Emit(ctx, bob, event.TypingState{Room: "lobby", Active: true}); err != nil {
		t.Fatal(err)
	}
	equal(t, next[event.TypingUser](alice), event.TypingUser{Room: "lobby", User: b, Active: true})
	if err := event.SetTyping.Emit(ctx, carol, event.TypingState{Room: "lobby", Active: true}); err != nil {
		t.Fatal(err)
	}
	second := ask(bob, event.Message, event.Post{Room: "lobby", Text: "second", Image: &event.Image{Data: png}})
	equal(t, next[event.Delivery](alice), event.Delivery{
		ID: second.ID, Time: second.Time, Room: "lobby", From: b, Text: "second", Image: &event.Image{Type: "image/png", Size: len(png), Data: png},
	})
	for _, to := range []*peer{bob, carol} {
		whisper := ask(alice, event.Direct, event.DirectPost{To: to.ID(), Text: "psst", Image: &event.Image{Name: "dot.png", Data: png}})
		equal(t, next[event.Delivery](to), event.Delivery{
			ID: whisper.ID, Time: whisper.Time, From: a, Text: "psst", Image: &event.Image{Name: "dot.png", Type: "image/png", Size: len(png), Data: png},
		})
	}

	refused(carol, event.Message, event.Post{Room: "lobby", Text: "x"}, event.CodeNotMember)
	refused(carol, event.Message, event.Post{Room: "nowhere", Text: "x"}, event.CodeNotMember)
	refused(carol, event.Leave, "lobby", event.CodeNotMember)
	refused(carol, event.Join, " ", event.CodeInvalid)
	refused(carol, event.Join, strings.Repeat("x", event.MaxRoomName+1), event.CodeInvalid)
	refused(carol, event.Direct, event.DirectPost{To: "nobody", Text: "x"}, event.CodeNoUser)
	refused(carol, event.Direct, event.DirectPost{To: "room:lobby", Text: "x"}, event.CodeNoUser)
	refused(carol, event.Message, event.Post{Room: "other", Text: strings.Repeat("x", event.MaxText+1)}, event.CodeInvalid)
	refused(carol, event.Message, event.Post{Room: "other"}, event.CodeInvalid)
	refused(carol, event.Message, event.Post{Room: "other", Image: &event.Image{Type: "image/png", Data: []byte("<svg>")}}, event.CodeInvalid)
	refused(carol, event.Message, event.Post{Room: "other", Image: &event.Image{Data: append(slices.Clone(png), make([]byte, event.MaxImageSize)...)}}, event.CodeInvalid)
	refused(carol, event.Message, event.Post{Room: "other", Image: &event.Image{Name: strings.Repeat("я", event.MaxImageName+1), Data: png}}, event.CodeInvalid)
	refused(carol, event.Message, event.Post{Room: "other", Text: strings.Repeat("я", event.MaxText+1), Image: &event.Image{Data: png}}, event.CodeInvalid)
	ask(carol, event.Message, event.Post{Room: "other", Text: strings.Repeat("я", event.MaxText), Image: &event.Image{Name: strings.Repeat("я", event.MaxImageName), Data: png}})

	// Bob leaves the room, returns and then leaves the chat.
	ask(bob, event.Leave, "lobby")
	equal(t, next[event.RoomPresence](alice), event.RoomPresence{Room: "lobby", User: b})
	refused(bob, event.Message, event.Post{Room: "lobby", Text: "x"}, event.CodeNotMember)
	ask(bob, event.Join, "lobby")
	if h := next[event.RoomHistory](bob); len(h.Messages) != 2 || h.Messages[1].ID != second.ID {
		t.Errorf("the history is %+v", h)
	}
	equal(t, next[event.RoomPresence](alice), event.RoomPresence{Room: "lobby", User: b, Online: true})
	if err := bob.Close(); err != nil {
		t.Fatal(err)
	}
	equal(t, next[event.RoomPresence](alice), event.RoomPresence{Room: "lobby", User: b})

	metrics := get(t, url+"/metrics")
	for _, want := range []string{
		`socketio_events_received_total{event="message",nsp="/chat",result="ok"} 3`,
		"go_memstats_heap_inuse_bytes ",
	} {
		if !strings.Contains(metrics, "\n"+want) {
			t.Errorf("the metrics have no %s", want)
		}
	}
}

// TestRoomOfAnID: a client can join a room that is called like the socket ID of another one. That is not the room
// that the other socket has under its ID: the direct messages still reach their user, and nobody else.
func TestRoomOfAnID(t *testing.T) {
	ctx := bounded(t)
	url := start(ctx, t)
	alice, a := enter(ctx, t, url, "alice")
	bob, _ := enter(ctx, t, url, "bob")
	eve, e := enter(ctx, t, url, "eve")
	ask(eve, event.Join, string(a.ID))
	equal(t, next[event.RoomHistory](eve), event.RoomHistory{Room: string(a.ID), Members: []event.User{e}, Messages: []event.Delivery{}})
	ask(eve, event.Message, event.Post{Room: string(a.ID), Text: "to nobody"})
	for _, to := range []*peer{alice, eve} {
		ask(bob, event.Direct, event.DirectPost{To: to.ID(), Text: "for " + string(to.ID())})
		if got := next[event.Delivery](to); got.Text != "for "+string(to.ID()) {
			t.Errorf("got %+v", got)
		}
	}
}

// TestLeave: who has left a room gets nothing of it any more.
func TestLeave(t *testing.T) {
	ctx := bounded(t)
	url := start(ctx, t)
	alice, _ := enter(ctx, t, url, "alice")
	bob, _ := enter(ctx, t, url, "bob")
	ask(alice, event.Join, "lobby")
	ask(bob, event.Join, "lobby")
	next[event.RoomHistory](bob)
	ask(bob, event.Leave, "lobby")
	ask(alice, event.Message, event.Post{Room: "lobby", Text: "to the room"})
	ask(alice, event.Direct, event.DirectPost{To: bob.ID(), Text: "to bob"})
	if got := next[event.Delivery](bob); got.Text != "to bob" {
		t.Errorf("got %+v", got)
	}
}

// TestNickname: the server refuses a client without a nickname and says why.
func TestNickname(t *testing.T) {
	ctx := bounded(t)
	url := start(ctx, t)
	for _, opts := range [][]client.Option{nil, {auth(t, " ")}, {auth(t, strings.Repeat("я", event.MaxNickname+1))}} {
		err := newPeer(ctx, t, url+event.Namespace, opts...).Connect(ctx)
		var rejected *socketio.ConnectError
		if !errors.As(err, &rejected) || string(rejected.Data) != `{"code":"invalid"}` {
			t.Errorf("got %v", err)
		}
	}
	enter(ctx, t, url, strings.Repeat("я", event.MaxNickname))
}

func get(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: %s %v", url, resp.Status, err)
	}
	return string(body)
}
