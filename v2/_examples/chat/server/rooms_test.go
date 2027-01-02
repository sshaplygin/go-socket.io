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

// TestHistoryKeepsTheLast: a client that joins gets the last 50 messages of the room, the oldest first, also
// when nobody was in it meanwhile.
func TestHistoryKeepsTheLast(t *testing.T) {
	// The deadline is only how long a failed test waits.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer func() { _ = srv.Close() }()
	if err := Register(ctx, srv); err != nil {
		t.Fatal(err)
	}
	cl, err := client.New(ts.URL+event.Namespace, client.WithAuth(json.RawMessage(`{"nickname":"alice"}`)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()
	histories := make(chan event.RoomHistory, 2)
	if err := event.History.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, h event.RoomHistory) error {
		histories <- h
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := cl.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	join := func() event.RoomHistory {
		t.Helper()
		if _, err := event.Join.EmitWithAck(ctx, cl, "lobby"); err != nil {
			t.Fatal(err)
		}
		select {
		case h := <-histories:
			return h
		case <-ctx.Done():
			t.Fatal("no history")
			panic("unreachable")
		}
	}
	join()
	for i := range event.MaxHistory + 2 {
		if _, err := event.Message.EmitWithAck(ctx, cl, event.Post{Room: "lobby", Text: strconv.Itoa(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := event.Leave.EmitWithAck(ctx, cl, "lobby"); err != nil {
		t.Fatal(err)
	}
	messages := join().Messages
	if len(messages) != event.MaxHistory {
		t.Fatalf("%d messages, want %d", len(messages), event.MaxHistory)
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
