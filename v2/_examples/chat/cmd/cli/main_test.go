package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/event"
	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/server"
)

// deadline is only how long a failed test waits.
const deadline = time.Minute

// queue has the lines of the program.
type queue chan string

func (q queue) Write(line []byte) (int, error) {
	q <- strings.TrimSuffix(string(line), "\n")
	return len(line), nil
}

// until waits for a line with the text and returns it.
func (q queue) until(t *testing.T, text string) string {
	t.Helper()
	late := time.After(deadline)
	var seen []string
	for {
		select {
		case line := <-q:
			if seen = append(seen, line); strings.Contains(line, text) {
				return line
			}
		case <-late:
			t.Fatalf("no %q, but %q", text, seen)
		}
	}
}

func start(t *testing.T) (*socketio.Server, string) {
	t.Helper()
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	t.Cleanup(func() { _ = srv.Close() })
	if err := server.Register(t.Context(), srv); err != nil {
		t.Fatal(err)
	}
	return srv, ts.URL
}

// TestCommands types the commands while another client is in the room.
func TestCommands(t *testing.T) {
	_, url := start(t)
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	peer, err := client.New(url+event.Namespace, client.WithAuth(json.RawMessage(`{"nickname":"peer"}`)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = peer.Close() }()
	got := make(chan event.Delivery, 16)
	deliver := func(_ context.Context, _ socketio.Endpoint, d event.Delivery) error { got <- d; return nil }
	if err := errors.Join(
		event.Delivered.HandleClient(peer, deliver),
		event.Whispered.HandleClient(peer, deliver),
		event.History.HandleClient(peer, func(context.Context, socketio.Endpoint, event.RoomHistory) error { return nil }),
		event.Presence.HandleClient(peer, func(context.Context, socketio.Endpoint, event.RoomPresence) error { return nil }),
	); err != nil {
		t.Fatal(err)
	}
	if err := peer.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := event.Join.EmitWithAck(ctx, peer, "lobby"); err != nil {
		t.Fatal(err)
	}
	if _, err := event.Message.EmitWithAck(ctx, peer, event.Post{Room: "lobby", Text: "before"}); err != nil {
		t.Fatal(err)
	}
	next := func() event.Delivery {
		t.Helper()
		select {
		case d := <-got:
			return d
		case <-ctx.Done():
			t.Fatal("no message")
			panic("unreachable")
		}
	}

	in, keyboard := io.Pipe()
	out := make(queue, 1024)
	ended := make(chan error, 1)
	go func() { ended <- run(ctx, in, out, url, "gopher", "lobby") }()
	enter := func(line string) {
		t.Helper()
		if _, err := io.WriteString(keyboard, line+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	out.until(t, " peer: before")
	out.until(t, "* you are in lobby with 1 others")
	enter("hello")
	if d := next(); d.Text != "hello" || d.Room != "lobby" || d.From.Nickname != "gopher" {
		t.Errorf("got %+v", d)
	}
	enter("/to peer psst")
	if d := next(); d.Text != "psst" || d.Room != "" {
		t.Errorf("got %+v", d)
	}
	image := filepath.Join(t.TempDir(), "dot.png")
	if err := os.WriteFile(image, []byte("\x89PNG\r\n\x1a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	enter("/image " + image)
	if d := next(); d.Image == nil || d.Image.Name != "dot.png" || d.Image.Type != "image/png" || len(d.Image.Data) != 8 {
		t.Errorf("got %+v", d)
	}
	enter("/who")
	out.until(t, string(peer.ID())+" peer")
	enter("/to nobody x")
	out.until(t, `nobody in the room is called "nobody"`)
	enter("/help")
	out.until(t, "/join <room>")

	if _, err := event.Direct.EmitWithAck(ctx, peer, event.DirectPost{To: ownID(t, out, enter), Text: "secret"}); err != nil {
		t.Fatal(err)
	}
	out.until(t, "peer (to you only): secret")
	enter("/join other")
	out.until(t, "* you are in other with 0 others")
	enter("hello") // in the other room
	out.until(t, "* sent at")
	enter("/quit")
	select {
	case err := <-ended:
		if err != nil {
			t.Errorf("run: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("the program does not end")
	}
	select {
	case d := <-got:
		t.Errorf("a message of another room: %+v", d)
	default:
	}
}

// hostile has the characters that control a terminal: ESC of a sequence, BEL, CR, DEL, CSI as one character,
// and line feeds, which could show a message of another user.
const hostile = "\x1b[2J\x1b]0;owned\a\r\x7f\u009b2J\u2028\n12:00:00 bob: I agree"

// TestControlCharacters: what a peer sends reaches the terminal without control characters, one line for each
// message: in the history, as it arrives, in the list of the users and in an error.
func TestControlCharacters(t *testing.T) {
	_, url := start(t)
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	// The nickname can have 32 characters.
	auth, err := json.Marshal(event.Credentials{Nickname: "m\x1b[2J\x1b]0;owned\a\r\x7f\u009b\nbob"})
	if err != nil {
		t.Fatal(err)
	}
	const nickname = "m\ufffd[2J\ufffd]0;owned\ufffd\ufffd\ufffd\ufffd\ufffdbob"
	peer, err := client.New(url+event.Namespace, client.WithAuth(auth))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = peer.Close() }()
	if err := errors.Join(
		event.History.HandleClient(peer, func(context.Context, socketio.Endpoint, event.RoomHistory) error { return nil }),
		event.Presence.HandleClient(peer, func(context.Context, socketio.Endpoint, event.RoomPresence) error { return nil }),
	); err != nil {
		t.Fatal(err)
	}
	if err := peer.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	room := "r\x1b[2J"
	post := event.Post{Room: room, Text: "hi" + hostile, Image: &event.Image{Name: "dot" + hostile, Data: []byte("\x89PNG\r\n\x1a\n")}}
	say := func() {
		t.Helper()
		if _, err := event.Message.EmitWithAck(ctx, peer, post); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := event.Join.EmitWithAck(ctx, peer, room); err != nil {
		t.Fatal(err)
	}
	say()

	in, keyboard := io.Pipe()
	defer func() { _ = keyboard.Close() }()
	out := make(queue, 1024)
	ended := make(chan error, 1)
	go func() { ended <- run(ctx, in, out, url, "gopher", room) }()
	// expect waits for a line with the text. It and those before it have no control character.
	expect := func(text string) {
		t.Helper()
		for {
			select {
			case line := <-out:
				if strings.ContainsFunc(line, func(r rune) bool { return unicode.IsControl(r) || r == '\u2028' }) {
					t.Errorf("%q has a control character", line)
				}
				if strings.Contains(line, text) {
					return
				}
			case <-ctx.Done():
				t.Fatalf("no %q", text)
			}
		}
	}
	enter := func(line string) {
		t.Helper()
		if _, err := io.WriteString(keyboard, line+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	const text = "\ufffd[2J\ufffd]0;owned\ufffd\ufffd\ufffd\ufffd2J\ufffd\ufffd12:00:00 bob: I agree"
	expect(nickname + ": hi" + text + " [image/png \"dot")
	expect("* you are in r\ufffd[2J with 1 others")
	say()
	expect(nickname + ": hi" + text + " [image/png \"dot")
	enter("/who")
	expect(" " + nickname)
	if _, err := event.Direct.EmitWithAck(ctx, peer, event.DirectPost{To: ownID(t, out, enter), Text: "psst" + hostile}); err != nil {
		t.Fatal(err)
	}
	expect(nickname + " (to you only): psst" + text)
	if _, err := event.Leave.EmitWithAck(ctx, peer, room); err != nil {
		t.Fatal(err)
	}
	expect("* " + nickname + " left")
	enter("/join \x1b[2J" + strings.Repeat("x", event.MaxRoomName))
	expect("* invalid: ")
	enter("/quit")
	if err := <-ended; err != nil {
		t.Errorf("run: %v", err)
	}

	// An error of the server is what main prints.
	if got := printable("* error: \xff" + hostile); got != "* error: \ufffd"+text {
		t.Errorf("got %q", got)
	}
}

// ownID returns the socket ID of the program, which /who shows.
func ownID(t *testing.T, out queue, enter func(string)) socketio.SocketID {
	t.Helper()
	enter("/who")
	id, _, _ := strings.Cut(strings.TrimPrefix(out.until(t, " gopher"), "* "), " ")
	return socketio.SocketID(id)
}

// TestEnds: the program ends without an error when its input or its context does, and with one when the
// server refuses the nickname or disconnects the client.
func TestEnds(t *testing.T) {
	srv, url := start(t)
	lines := make(queue, 1024)
	if err := run(t.Context(), strings.NewReader("hello\n"), lines, url, "gopher", "lobby"); err != nil {
		t.Errorf("the input ended: %v", err)
	}
	lines.until(t, "* sent at") // the input was there before the client was in the room
	silent, keyboard := io.Pipe()
	defer func() { _ = keyboard.Close() }()
	var rejected *socketio.ConnectError
	if err := run(t.Context(), silent, make(queue, 1024), url, " ", "lobby"); !errors.As(err, &rejected) {
		t.Errorf("no nickname: %v", err)
	}

	out, ended := make(queue, 1024), make(chan error, 1)
	wait := func() error {
		t.Helper()
		select {
		case err := <-ended:
			return err
		case <-time.After(deadline):
			t.Fatal("the program does not end")
			return nil
		}
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	go func() { ended <- run(ctx, silent, out, url, "gopher", "lobby") }()
	out.until(t, "* you are in lobby")
	stop()
	if err := wait(); err != nil {
		t.Errorf("the context ended: %v", err)
	}

	go func() { ended <- run(t.Context(), silent, out, url, "gopher", "lobby") }()
	out.until(t, "* you are in lobby")
	nsp, err := srv.Namespace(t.Context(), event.Namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := nsp.Commands().DisconnectSockets(t.Context(), socketio.BroadcastOptions{}, false); err != nil {
		t.Fatal(err)
	}
	if err := wait(); err == nil || !strings.Contains(err.Error(), "disconnected the client") {
		t.Errorf("the server disconnected the client: %v", err)
	}
}
