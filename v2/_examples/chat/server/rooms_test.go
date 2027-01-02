package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/event"
)

// bounded returns a context whose deadline is only how long a failed test waits.
func bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// start starts a server with the namespace /chat.
func start(ctx context.Context, t *testing.T) (*rooms, string) {
	t.Helper()
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	t.Cleanup(func() { _ = srv.Close() })
	r, err := register(ctx, srv)
	if err != nil {
		t.Fatal(err)
	}
	return r, ts.URL
}

// connect connects a client and returns the histories that it gets.
func connect(ctx context.Context, t *testing.T, url string) (*client.Client, <-chan event.RoomHistory) {
	t.Helper()
	cl, err := client.New(url+event.Namespace, client.WithAuth(json.RawMessage(`{"nickname":"alice"}`)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	histories := make(chan event.RoomHistory, 2*event.MaxRooms)
	if err := errors.Join(
		event.History.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, h event.RoomHistory) error {
			histories <- h
			return nil
		}),
		event.Presence.HandleClient(cl, func(context.Context, socketio.Endpoint, event.RoomPresence) error { return nil }),
	); err != nil {
		t.Fatal(err)
	}
	if err := cl.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	return cl, histories
}

// ask sends Join or Leave, whose answer has to have the code, or to be no refusal when that is empty.
func ask(ctx context.Context, t *testing.T, cl *client.Client, e socketio.AckEvent[string, struct{}], room, code string) {
	t.Helper()
	_, err := e.EmitWithAck(ctx, cl, room)
	var refusal *socketio.AckError
	if code == "" && err != nil || code != "" && (!errors.As(err, &refusal) || refusal.Code != code) {
		t.Fatalf("%s %s: %v, want the code %q", e.Name(), room, err, code)
	}
}

// TestHistoryKeepsTheLast: a client that joins gets the last 50 messages of the room, the oldest first, also
// when nobody was in it meanwhile.
func TestHistoryKeepsTheLast(t *testing.T) {
	ctx := bounded(t)
	_, url := start(ctx, t)
	cl, histories := connect(ctx, t, url)
	join := func() event.RoomHistory {
		t.Helper()
		ask(ctx, t, cl, event.Join, "lobby", "")
		select {
		case h := <-histories:
			return h
		case <-ctx.Done():
			t.Fatal("no history")
			panic("unreachable")
		}
	}
	join()
	for i := range 52 {
		if _, err := event.Message.EmitWithAck(ctx, cl, event.Post{Room: "lobby", Text: strconv.Itoa(i)}); err != nil {
			t.Fatal(err)
		}
	}
	ask(ctx, t, cl, event.Leave, "lobby", "")
	messages := join().Messages
	if len(messages) != 50 { // the contract of the stage, and not what the constant is
		t.Fatalf("%d messages, want 50", len(messages))
	}
	for i, m := range messages {
		if m.Text != strconv.Itoa(i+2) {
			t.Errorf("message %d is %q", i, m.Text)
		}
	}
}

// TestHistoryFits: the largest History is an event that the server can send and a client takes.
func TestHistoryFits(t *testing.T) {
	// "<" is the character with the longest encoding, 6 bytes.
	user := event.User{ID: socketio.SocketID(strings.Repeat("x", 20)), Nickname: strings.Repeat("<", event.MaxNickname)}
	h := event.RoomHistory{Room: strings.Repeat("<", event.MaxRoomName)}
	for range event.MaxMembers {
		h.Members = append(h.Members, user)
	}
	for range event.MaxHistory {
		h.Messages = append(h.Messages, event.Delivery{
			ID: strings.Repeat("x", 26), Time: time.Unix(0, 1).UTC(), Room: h.Room, From: user, Text: strings.Repeat("<", event.MaxText),
			Image: &event.Image{Name: strings.Repeat("<", event.MaxImageName), Type: "image/jpeg", Size: event.MaxImageSize},
		})
	}
	data, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	if limit := 1<<20 - 1<<10; len(data) > limit {
		t.Errorf("%d bytes, want at most %d", len(data), limit)
	}
}

// TestRoomLimit: a new room takes the place of one that nobody is in, and is refused when there is none.
func TestRoomLimit(t *testing.T) {
	r := &rooms{byName: map[string]*room{}}
	kept := make([]*room, maxRooms)
	for i := range kept {
		var err error
		if kept[i], err = r.enter(strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	if same, err := r.enter("0"); err != nil || same != kept[0] {
		t.Errorf("a room that is there: %v", err)
	}
	r.release(kept[0])
	_, err := r.enter("new")
	var refusal *socketio.AckError
	if !errors.As(err, &refusal) || refusal.Code != event.CodeTooManyRooms {
		t.Errorf("a room without a place: %v", err)
	}
	r.release(kept[7])
	if _, err := r.enter("new"); err != nil {
		t.Errorf("a room in the place of an empty one: %v", err)
	}
	if len(r.byName) != maxRooms || r.byName["7"] != nil {
		t.Errorf("%d rooms, the empty one among them: %t", len(r.byName), r.byName["7"] != nil)
	}
}

// TestFullRoom: a room has at most 500 members, and a client that leaves gives its place to another one.
func TestFullRoom(t *testing.T) {
	ctx := bounded(t)
	r, url := start(ctx, t)
	full := &room{users: 499, members: map[socketio.SocketID]event.User{}}
	for i := range full.users {
		id := socketio.SocketID(strconv.Itoa(i))
		full.members[id] = event.User{ID: id, Nickname: "user"}
	}
	r.byName["lobby"] = full // nobody uses it yet
	first, histories := connect(ctx, t, url)
	late, _ := connect(ctx, t, url)
	ask(ctx, t, first, event.Join, "lobby", "")
	select {
	case h := <-histories:
		if len(h.Members) != 500 {
			t.Errorf("%d members, want 500", len(h.Members))
		}
	case <-ctx.Done():
		t.Fatal("no history")
	}
	ask(ctx, t, late, event.Join, "lobby", event.CodeRoomFull)
	r.mu.Lock()
	if full.users != 500 {
		t.Errorf("the room counts %d users, want 500", full.users)
	}
	r.mu.Unlock()
	ask(ctx, t, first, event.Leave, "lobby", "")
	ask(ctx, t, late, event.Join, "lobby", "")
}

// TestRoomsOfAClient: a client is in at most 10 of the 500 rooms of the server, and a room gives its place back
// when its last user leaves it or disconnects.
func TestRoomsOfAClient(t *testing.T) {
	const own, all = 10, 500 // the contract of the stage, and not what the constants are
	ctx := bounded(t)
	_, url := start(ctx, t)
	name := func(i, j int) string { return strconv.Itoa(i) + "-" + strconv.Itoa(j) }
	clients := make([]*client.Client, all/own)
	for i := range clients {
		clients[i], _ = connect(ctx, t, url)
		for j := range own {
			ask(ctx, t, clients[i], event.Join, name(i, j), "")
			ask(ctx, t, clients[i], event.Join, name(i, j), "") // has no effect
		}
		if i == 0 {
			ask(ctx, t, clients[i], event.Join, "more", event.CodeTooManyRooms)
		}
	}
	late, _ := connect(ctx, t, url)
	ask(ctx, t, late, event.Join, "more", event.CodeTooManyRooms) // of the server
	ask(ctx, t, clients[0], event.Leave, name(0, 0), "")
	ask(ctx, t, late, event.Join, "more", "")
	ask(ctx, t, late, event.Join, "another", event.CodeTooManyRooms)
	if err := clients[1].Close(); err != nil {
		t.Fatal(err)
	}
	for { // the server gets the DISCONNECT beside the next Join
		_, err := event.Join.EmitWithAck(ctx, late, "another")
		if err == nil {
			break
		}
		if refusal := new(socketio.AckError); !errors.As(err, &refusal) || refusal.Code != event.CodeTooManyRooms {
			t.Fatal(err)
		}
	}
}
