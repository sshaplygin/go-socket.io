package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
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
	if err := server.Register(t.Context(), srv); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	t.Cleanup(func() { _ = srv.Close() })
	return srv, ts.URL
}

// newPeer connects another client, which is in the room lobby. got has the messages to it, and gone the users
// that have left the room.
func newPeer(t *testing.T, url string) (peer *client.Client, got <-chan event.Delivery, gone <-chan event.User) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	peer, err := client.New(url+event.Namespace, client.WithAuth(json.RawMessage(`{"nickname":"peer"}`)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	messages, users := make(chan event.Delivery, 16), make(chan event.User, 16)
	deliver := func(_ context.Context, _ socketio.Endpoint, d event.Delivery) error { messages <- d; return nil }
	if err := errors.Join(
		event.Delivered.HandleClient(peer, deliver),
		event.Whispered.HandleClient(peer, deliver),
		event.History.HandleClient(peer, func(context.Context, socketio.Endpoint, event.RoomHistory) error { return nil }),
		event.Presence.HandleClient(peer, func(_ context.Context, _ socketio.Endpoint, p event.RoomPresence) error {
			if !p.Online {
				users <- p.User
			}
			return nil
		}),
	); err != nil {
		t.Fatal(err)
	}
	if err := peer.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := event.Join.EmitWithAck(ctx, peer, "lobby"); err != nil {
		t.Fatal(err)
	}
	return peer, messages, users
}

// TestCommands types the commands while another client is in the room.
func TestCommands(t *testing.T) {
	_, url := start(t)
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	peer, got, gone := newPeer(t, url)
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
	select {
	case u := <-gone: // the program has left the room lobby
		if u.Nickname != "gopher" {
			t.Errorf("%+v left", u)
		}
	case <-ctx.Done():
		t.Fatal("the program is still in the room lobby")
	}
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

// site has an address that outlives its servers.
type site struct {
	t   *testing.T
	url string
	srv atomic.Pointer[socketio.Server] // nil while there is none
}

func newSite(t *testing.T) *site {
	s := &site{t: t}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if srv := s.srv.Load(); srv != nil {
			srv.ServeHTTP(w, r)
		} else {
			http.Error(w, "no server", http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(ts.Close)
	t.Cleanup(s.stop)
	s.url = ts.URL
	return s
}

// start starts a server with the handlers that register sets. A client that dials all the time reaches it only
// then, because it would be refused by a server without the namespace.
func (s *site) start(register func(context.Context, *socketio.Server) error) {
	s.t.Helper()
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		s.t.Fatal(err)
	}
	if err := register(s.t.Context(), srv); err != nil {
		_ = srv.Close()
		s.t.Fatal(err)
	}
	s.srv.Store(srv)
}

// stop ends the server as the program does.
func (s *site) stop() {
	if srv := s.srv.Swap(nil); srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), deadline)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			s.t.Errorf("shutdown: %v", err)
		}
	}
}

// begin runs the program in the room lobby. The result types a line.
func begin(t *testing.T, url string) (out queue, enter func(line string)) {
	t.Helper()
	return beginWith(t, func(in io.Reader, out io.Writer) error { return run(t.Context(), in, out, url, "gopher", "lobby") })
}

func beginWith(t *testing.T, run func(io.Reader, io.Writer) error) (out queue, enter func(line string)) {
	t.Helper()
	in, keyboard := io.Pipe()
	out = make(queue, 1024)
	ended := make(chan error, 1)
	go func() { ended <- run(in, out) }()
	t.Cleanup(func() {
		_ = keyboard.Close()
		if err := <-ended; err != nil {
			t.Errorf("run: %v", err)
		}
	})
	return out, func(line string) {
		t.Helper()
		if _, err := io.WriteString(keyboard, line+"\n"); err != nil {
			t.Fatal(err)
		}
	}
}

// TestOffline: a line typed while there is no server is refused at once. After the reconnection the program is
// in the room that it shows, and a message reaches that room.
func TestOffline(t *testing.T) {
	for _, line := range []string{"lost", "/join other", "/to gopher lost", "/who"} {
		t.Run(line, func(t *testing.T) {
			t.Parallel() // the client waits about a second before it dials again
			site := newSite(t)
			site.start(server.Register)
			out, enter := begin(t, site.url)
			out.until(t, "* you are in lobby")
			site.stop()
			out.until(t, "* disconnected")
			enter(line)
			out.until(t, "* there is no connection")

			site.start(server.Register)
			out.until(t, "* you are in lobby")
			_, got, _ := newPeer(t, site.url)
			enter("hello")
			select {
			case d := <-got:
				if d.Text != "hello" {
					t.Errorf("got %+v", d)
				}
			case <-time.After(deadline):
				t.Fatal("no message")
			}
		})
	}
}

// answers registers handlers of /chat that send what they get to seen. join decides on the nth Join.
func answers(seen chan<- string, join func(n int, s *socketio.Socket) error) func(context.Context, *socketio.Server) error {
	return func(ctx context.Context, srv *socketio.Server) error {
		nsp, err := srv.Namespace(ctx, event.Namespace)
		if err != nil {
			return err
		}
		n := 0 // one client, whose events come one after another, also those of two connections
		return errors.Join(
			event.Join.Handle(nsp, func(ctx context.Context, s *socketio.Socket, room string) (struct{}, error) {
				seen <- "join " + room
				n++
				return struct{}{}, join(n, s)
			}),
			event.Leave.Handle(nsp, func(_ context.Context, _ *socketio.Socket, room string) (struct{}, error) {
				seen <- "leave " + room
				return struct{}{}, nil
			}),
			event.Message.Handle(nsp, func(_ context.Context, _ *socketio.Socket, p event.Post) (event.Receipt, error) {
				seen <- "message to " + p.Room
				return event.Receipt{}, nil
			}),
		)
	}
}

func history(s *socketio.Socket, room string) error {
	return event.History.Emit(s.Context(), s, event.RoomHistory{Room: room, Members: []event.User{{ID: s.ID()}}})
}

func expect(t *testing.T, seen <-chan string, want ...string) {
	t.Helper()
	for _, want := range want {
		select {
		case got := <-seen:
			if got != want {
				t.Fatalf("the server got %q, want %q", got, want)
			}
		case <-time.After(deadline):
			t.Fatalf("the server did not get %q", want)
		}
	}
}

// TestRefusedRoom: the program goes to the room that has refused it when the user asks for that.
func TestRefusedRoom(t *testing.T) {
	seen := make(chan string, 16)
	site := newSite(t)
	site.start(answers(seen, func(n int, s *socketio.Socket) error {
		if n == 1 {
			return &socketio.AckError{Code: event.CodeRoomFull, Message: "full"}
		}
		return history(s, "lobby")
	}))
	out, enter := begin(t, site.url)
	out.until(t, "* not in lobby: full")
	enter("/join lobby")
	out.until(t, "* you are in lobby")
	enter("/join lobby") // no effect
	enter("hello")
	out.until(t, "* sent at")
	expect(t, seen, "join lobby", "join lobby", "message to lobby")
}

// TestJoinWithoutAnswer: the connection is lost after the program has shown the other room and before the
// answer. The next connection begins with the Join of the room that is shown, and nothing of the command
// reaches it.
func TestJoinWithoutAnswer(t *testing.T) {
	seen := make(chan string, 16)
	site := newSite(t)
	site.start(answers(seen, func(n int, s *socketio.Socket) error {
		if n == 1 {
			return history(s, "lobby")
		}
		err := history(s, "other")
		<-s.Context().Done()
		return err
	}))
	out, enter := begin(t, site.url)
	out.until(t, "* you are in lobby")
	enter("/join other")
	out.until(t, "* you are in other")
	site.stop()
	out.until(t, "* the connection was lost before the answer")
	site.start(answers(seen, func(_ int, s *socketio.Socket) error { return history(s, "other") }))
	out.until(t, "* you are in other")
	enter("hello")
	out.until(t, "* sent at")
	expect(t, seen, "join lobby", "join other", "join other", "message to other")
}

// TestJoinAgain: the name of the room has bytes that are no UTF-8, and the program knows the room when the user
// asks for it again. The server sends the History once, and the input goes on.
func TestJoinAgain(t *testing.T) {
	_, url := start(t)
	out, enter := begin(t, url)
	out.until(t, "* you are in lobby")
	enter("/join caf\xe9\xff")
	out.until(t, "* you are in caf\ufffd\ufffd with 0 others")
	enter("/join caf\xe9\xff")
	enter("hello")
	out.until(t, "* sent at")
}

// patient is bounds.answer for a server that answers.
func patient(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, deadline)
}

// TestNoHistory: a server that accepts each Join without a History does not stop the input.
func TestNoHistory(t *testing.T) {
	seen := make(chan string, 16)
	site := newSite(t)
	site.start(answers(seen, func(int, *socketio.Socket) error { return nil }))
	out, enter := beginWith(t, func(in io.Reader, out io.Writer) error {
		return runWithin(t.Context(), in, out, site.url, "gopher", "lobby", bounds{history: time.Millisecond, answer: patient})
	})
	out.until(t, "* you are in lobby")
	enter("hello")
	out.until(t, "* sent at")
	enter("/join other")
	out.until(t, "* you are in other")
	enter("hello")
	out.until(t, "* sent at")
	expect(t, seen, "join lobby", "message to lobby", "join other", "leave lobby", "message to other")

	site.stop()
	out.until(t, "* disconnected")
	site.start(answers(seen, func(int, *socketio.Socket) error { return nil }))
	out.until(t, "* you are in other")
	enter("hello")
	out.until(t, "* sent at")
	expect(t, seen, "join other", "message to other")
}

// TestNoAnswer: the program ends when a Join or a Leave has no answer in time and the connection goes on.
func TestNoAnswer(t *testing.T) {
	for i, silent := range []string{"join of the room lobby", "join of the room other", "leave of the room lobby"} {
		t.Run(silent, func(t *testing.T) {
			site := newSite(t)
			site.start(func(ctx context.Context, srv *socketio.Server) error {
				nsp, err := srv.Namespace(ctx, event.Namespace)
				if err != nil {
					return err
				}
				answer := func(s *socketio.Socket, e, room string) error {
					if e+" of the room "+room == silent {
						<-s.Context().Done()
						return s.Context().Err()
					}
					if e == event.Join.Name() {
						return history(s, room)
					}
					return nil
				}
				return errors.Join(
					event.Join.Handle(nsp, func(_ context.Context, s *socketio.Socket, room string) (struct{}, error) {
						return struct{}{}, answer(s, event.Join.Name(), room)
					}),
					event.Leave.Handle(nsp, func(_ context.Context, s *socketio.Socket, room string) (struct{}, error) {
						return struct{}{}, answer(s, event.Leave.Name(), room)
					}),
				)
			})
			var asked atomic.Int32
			b := bounds{history: deadline, answer: func(ctx context.Context) (context.Context, context.CancelFunc) {
				if int(asked.Add(1)) <= i {
					return patient(ctx)
				}
				return context.WithTimeout(ctx, 10*time.Millisecond) // of the one without an answer
			}}
			open, keyboard := io.Pipe()
			defer func() { _ = keyboard.Close() }()
			in := io.MultiReader(strings.NewReader("/join other\n"), open) // without an end
			ended := make(chan error, 1)
			go func() { ended <- runWithin(t.Context(), in, make(queue, 1024), site.url, "gopher", "lobby", b) }()
			select {
			case err := <-ended:
				if err == nil || !strings.Contains(err.Error(), "not answered the "+silent) {
					t.Errorf("got %v", err)
				}
			case <-time.After(deadline):
				t.Fatal("the program does not end")
			}
		})
	}
}

// TestDisconnectedWhileJoining: the server disconnects the client in place of an answer to its first Join, and
// the program ends.
func TestDisconnectedWhileJoining(t *testing.T) {
	site := newSite(t)
	site.start(answers(make(chan string, 16), func(_ int, s *socketio.Socket) error { return s.Disconnect() }))
	silent, keyboard := io.Pipe()
	defer func() { _ = keyboard.Close() }()
	ended := make(chan error, 1)
	go func() { ended <- run(t.Context(), silent, make(queue, 1024), site.url, "gopher", "lobby") }()
	select {
	case err := <-ended:
		if err == nil || !strings.Contains(err.Error(), "disconnected the client") {
			t.Errorf("got %v", err)
		}
	case <-time.After(deadline):
		t.Fatal("the program does not end")
	}
}

// ownID returns the socket ID of the program, which /who shows.
func ownID(t *testing.T, out queue, enter func(string)) socketio.SocketID {
	t.Helper()
	enter("/who")
	id, _, _ := strings.Cut(strings.TrimPrefix(out.until(t, " gopher"), "* "), " ")
	return socketio.SocketID(id)
}

// TestInput: a line that is too long is reported and not taken for the end of the input, whose error is that of
// the program.
func TestInput(t *testing.T) {
	_, url := start(t)
	broken := errors.New("broken")
	out := make(queue, 1024)
	input := io.MultiReader(strings.NewReader("one\n"+strings.Repeat("x", 3*maxLine)+"\nthree\n"), iotest.ErrReader(broken))
	if err := run(t.Context(), input, out, url, "gopher", "lobby"); !errors.Is(err, broken) {
		t.Errorf("got %v", err)
	}
	out.until(t, "* sent at")
	out.until(t, "* the line is too long")
	out.until(t, "* sent at")
	if err := run(t.Context(), strings.NewReader(strings.Repeat("x", 3*maxLine)), out, url, "gopher", "lobby"); err != nil {
		t.Errorf("the last line is too long: %v", err)
	}
	out.until(t, "* the line is too long")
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
