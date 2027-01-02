// Command cli is a client of the chat for the terminal. Each line that it reads is a message to the room,
// except the commands, which begin with a slash: /help lists them.
//
// Names and texts of other users cannot control the terminal: each message is one line of the output, and a
// control character in it is printed as U+FFFD, the replacement character.
package main

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/event"
)

const help = `/join <room>         go to another room
/who                 list the users of the room
/to <user> <text>    send to one user, by nickname or socket ID
/image <file>        send an image to the room
/quit                leave the chat`

// online are the commands that need a connection, as a message does.
var online = []string{"/join", "/who", "/to", "/image"}

// maxLine bounds a line of the input, in bytes. A message has at most event.MaxText characters.
const maxLine = 64 << 10

var (
	errLongLine = errors.New("the line is too long, so it was not sent")
	errQuit     = errors.New("quit") // the result of /quit
	errOffline  = errors.New("there is no connection to the server, so the line was not sent")
	errLost     = errors.New("the connection was lost before the answer: the server may have the line or not")
	// errNoAnswer ends the program: it could not tell in which room the client is.
	errNoAnswer = errors.New("the server has not answered")
)

func main() {
	addr := flag.String("addr", "http://127.0.0.1:8090", "address of the server")
	nickname := flag.String("name", "gopher", "nickname")
	room := flag.String("room", "lobby", "room to join")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Stdin, os.Stdout, *addr, *nickname, *room); err != nil {
		panic(errors.New(printable(err.Error())))
	}
}

// printable returns s with U+FFFD in place of each character that is for a terminal and not for a reader:
// the control characters, ESC and the line feed among them, and the two line separators of Unicode.
func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.In(r, unicode.Cc, unicode.Zl, unicode.Zp) {
			return unicode.ReplacementChar
		}
		return r // U+FFFD for a byte that is no UTF-8
	}, s)
}

// terminal writes the lines of a log.Logger, all that the program prints. Each Write is one line.
type terminal struct{ io.Writer }

func (t terminal) Write(line []byte) (int, error) {
	if _, err := io.WriteString(t.Writer, printable(strings.TrimSuffix(string(line), "\n"))+"\n"); err != nil {
		return 0, err
	}
	return len(line), nil
}

// bounds are how long the program waits for the server.
type bounds struct {
	history time.Duration                                               // for the History of a Join that is answered
	answer  func(context.Context) (context.Context, context.CancelFunc) // the context of a Join or a Leave
}

type chat struct {
	cl     *client.Client
	out    *log.Logger             // of a terminal
	end    context.CancelCauseFunc // ends the program
	bounds bounds

	mu sync.Mutex // the handlers of the events run beside the commands
	// conn is the context of the last connection whose Join was answered. It is done when the connection is
	// lost, and the client refuses to send an event with it then. With another context the event would wait
	// for the next connection and come before the Join of that one.
	conn   context.Context
	room   string // the one that the program has shown last: each connection begins with its Join
	member bool   // the server has accepted the last Join of room
	users  map[socketio.SocketID]event.User
	moved  chan struct{} // closed by the next enter, and then nil
}

// run is in the chat until ctx is done, the input ends, the server refuses or disconnects the client, or a Join
// or a Leave has had no answer for 30 s on a connection that goes on, the first Join of a connection included.
// When the connection is lost, the client connects again and returns to the room. What is typed meanwhile is
// refused.
func run(ctx context.Context, in io.Reader, out io.Writer, addr, nickname, room string) error {
	return runWithin(ctx, in, out, addr, nickname, room, bounds{
		history: 2 * time.Second,
		answer: func(ctx context.Context) (context.Context, context.CancelFunc) {
			return context.WithTimeout(ctx, 30*time.Second)
		},
	})
}

func runWithin(ctx context.Context, in io.Reader, out io.Writer, addr, nickname, room string, b bounds) error {
	auth, err := json.Marshal(event.Credentials{Nickname: nickname})
	if err != nil {
		return err
	}
	cl, err := client.New(strings.TrimSuffix(addr, "/")+event.Namespace, client.WithAuth(auth))
	if err != nil {
		return err
	}
	defer func() { _ = cl.Close() }()
	ctx, end := context.WithCancelCause(ctx)
	defer end(nil)
	defer context.AfterFunc(ctx, func() { _ = cl.Close() })() // so that no command waits for an answer
	entered := make(chan struct{})
	c := &chat{cl: cl, out: log.New(terminal{out}, "", 0), end: end, bounds: b, room: valid(room), moved: entered}
	if err := c.handle(); err != nil {
		return err
	}
	// cause returns what has ended ctx, if that is an error of the program.
	cause := func() error {
		if err := context.Cause(ctx); !errors.Is(err, context.Canceled) {
			return err
		}
		return nil
	}
	if err := cl.Connect(ctx); err != nil {
		if ctx.Err() != nil { // a rejection also goes to OnError, which ends ctx
			return cause()
		}
		return err
	}

	// Connect returns before the function of OnConnect, and a message has to come after its Join.
	select {
	case <-entered:
	case <-ctx.Done():
		return cause()
	}

	// Reading the terminal cannot be stopped, so this goroutine can outlive run.
	lines := make(chan input)
	go read(ctx, in, lines)
	for {
		select {
		case next := <-lines:
			if next.end {
				return next.err
			}
			err := next.err
			if err == nil {
				err = c.command(next.line)
			}
			if errors.Is(err, errQuit) {
				return nil
			} else if err != nil && ctx.Err() == nil {
				c.out.Printf("* %v", err)
			}
		case <-ctx.Done():
			return cause()
		}
	}
}

// input is a line, the error of a line, or the end of the input with its error.
type input struct {
	line string
	err  error
	end  bool
}

// read sends the lines of in and then its end to lines, until ctx is done.
func read(ctx context.Context, in io.Reader, lines chan<- input) {
	send := func(next input) bool {
		select {
		case lines <- next:
			return true
		case <-ctx.Done():
			return false
		}
	}
	for r := bufio.NewReaderSize(in, maxLine); ; {
		line, long, err := r.ReadLine() // a line or an error
		if err == nil {
			next := input{line: string(line)}
			if long {
				next = input{err: errLongLine}
			}
			for long && err == nil {
				_, long, err = r.ReadLine()
			}
			if !send(next) {
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
			}
			send(input{err: err, end: true})
			return
		}
	}
}

// enter takes the room of the connection of ctx. mu is held.
func (c *chat) enter(ctx context.Context, room string, member bool, users []event.User) {
	c.conn, c.room, c.member, c.users = ctx, room, member, map[socketio.SocketID]event.User{}
	for _, u := range users {
		c.users[u.ID] = u
	}
	if c.moved != nil {
		close(c.moved)
		c.moved = nil
	}
}

// handle registers the functions of the client.
func (c *chat) handle() error {
	c.cl.OnConnect(func(ctx context.Context, cl *client.Client) error {
		c.out.Printf("* connected as %s", cl.ID())
		c.mu.Lock()
		room := c.room
		if c.moved == nil {
			c.moved = make(chan struct{})
		}
		moved := c.moved
		c.mu.Unlock()
		err := c.ask(ctx, event.Join, room)
		if refused := new(socketio.AckError); errors.As(err, &refused) { // the user can go to another room
			c.mu.Lock()
			defer c.mu.Unlock()
			c.out.Printf("* not in %s: %s", room, refused.Message)
			c.enter(ctx, room, false, nil)
			return nil
		}
		if ctx.Err() != nil { // OnDisconnect follows, which it does not after an error
			return nil
		}
		if err != nil {
			c.end(err)
			return err
		}
		go c.settle(ctx, room, moved) // the handler of the History runs after this function
		return nil
	})
	c.cl.OnDisconnect(func(_ context.Context, _ *client.Client, reason string) {
		c.out.Printf("* disconnected: %s", reason)
		if reason == socketio.DisconnectReasonServerDisconnect { // the client does not connect again
			c.end(errors.New("the server has disconnected the client"))
		}
	})
	c.cl.OnError(func(_ context.Context, _ *client.Client, err error) {
		if errors.As(err, new(*socketio.ConnectError)) { // after a reconnection; Connect returns it too
			c.end(err)
			return
		}
		c.out.Printf("* error: %v", err)
	})
	return errors.Join(
		event.History.HandleClient(c.cl, func(ctx context.Context, _ socketio.Endpoint, h event.RoomHistory) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			for _, m := range h.Messages {
				c.print("", m)
			}
			c.out.Printf("* you are in %s with %d others", h.Room, len(h.Members)-1)
			c.enter(ctx, h.Room, true, h.Members)
			return nil
		}),
		event.Presence.HandleClient(c.cl, func(_ context.Context, _ socketio.Endpoint, p event.RoomPresence) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			if !c.member || p.Room != c.room { // the one that the client leaves
				return nil
			}
			verb := "joined"
			if p.Online {
				c.users[p.User.ID] = p.User
			} else {
				verb = "left"
				delete(c.users, p.User.ID)
			}
			c.out.Printf("* %s %s", p.User.Nickname, verb)
			return nil
		}),
		event.Delivered.HandleClient(c.cl, func(_ context.Context, _ socketio.Endpoint, m event.Delivery) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			if m.Room == c.room {
				c.print("", m)
			}
			return nil
		}),
		event.Whispered.HandleClient(c.cl, func(_ context.Context, _ socketio.Endpoint, m event.Delivery) error {
			c.print(" (to you only)", m)
			return nil
		}),
		event.Typing.HandleClient(c.cl, func(context.Context, socketio.Endpoint, event.TypingUser) error {
			return nil // for the page; a terminal has no place for it
		}),
	)
}

func (c *chat) print(to string, m event.Delivery) {
	image := ""
	if m.Image != nil {
		image = fmt.Sprintf(" [%s %q, %d bytes]", m.Image.Type, m.Image.Name, m.Image.Size)
	}
	c.out.Printf("%s %s%s: %s%s", m.Time.Local().Format(time.TimeOnly), m.From.Nickname, to, m.Text, image)
}

// command executes a line of the input. The answers are error-first: a refusal of the server is an
// *socketio.AckError.
func (c *chat) command(line string) error {
	line = strings.TrimSpace(line)
	name, rest, _ := strings.Cut(line, " ")
	switch {
	case line == "":
		return nil
	case name == "/quit":
		return errQuit
	case strings.HasPrefix(line, "/") && !slices.Contains(online, name):
		for line := range strings.Lines(help) {
			c.out.Print(line)
		}
		return nil
	}
	c.mu.Lock()
	ctx, room := c.conn, c.room
	c.mu.Unlock()
	if ctx.Err() != nil {
		return errOffline
	}
	err := c.send(ctx, room, name, line, strings.TrimSpace(rest))
	if errors.Is(err, socketio.ErrSocketClosed) || errors.Is(err, context.Canceled) {
		return errLost
	}
	if errors.Is(err, errNoAnswer) {
		c.end(err)
	}
	return err
}

// send executes a command of online, or sends line to the room, on the connection of ctx.
func (c *chat) send(ctx context.Context, room, name, line, rest string) error {
	switch name {
	case "/join":
		return c.join(ctx, rest)
	case "/who":
		for _, u := range c.members() {
			c.out.Printf("* %s %s", u.ID, u.Nickname)
		}
		return nil
	case "/to":
		to, text, _ := strings.Cut(rest, " ")
		u, err := c.find(to)
		if err != nil {
			return err
		}
		return c.sent(event.Direct.EmitWithAck(ctx, c.cl, event.DirectPost{To: u.ID, Text: text}))
	case "/image":
		data, err := os.ReadFile(rest)
		if err != nil {
			return err
		}
		if len(data) > event.MaxImageSize {
			return errors.New("the image is larger than 512 KiB")
		}
		image := &event.Image{Name: filepath.Base(rest), Data: data}
		return c.sent(event.Message.EmitWithAck(ctx, c.cl, event.Post{Room: room, Image: image}))
	default:
		return c.sent(event.Message.EmitWithAck(ctx, c.cl, event.Post{Room: room, Text: line}))
	}
}

func (c *chat) sent(r event.Receipt, err error) error {
	if err == nil {
		c.out.Printf("* sent at %s", r.Time.Local().Format(time.TimeOnly))
	}
	return err
}

// join goes to another room and then leaves the old one. When the connection is lost meanwhile, the next one
// begins with the room that the program shows, and the client is in no other.
func (c *chat) join(ctx context.Context, room string) error {
	room = valid(room)
	moved := make(chan struct{})
	c.mu.Lock()
	old, member := c.room, c.member
	if member && room == old {
		c.mu.Unlock()
		return nil
	}
	c.moved = moved
	c.mu.Unlock()
	if err := c.ask(ctx, event.Join, room); err != nil {
		return err
	}
	c.settle(ctx, room, moved)
	if ctx.Err() != nil || !member {
		return ctx.Err()
	}
	return c.ask(ctx, event.Leave, old)
}

// valid returns s as the JSON of an event has it, with U+FFFD for each byte that is no UTF-8. The server calls a
// room so, and the program compares the name with what the user types.
func valid(s string) string { return string([]rune(s)) }

// settle waits until the program is in the room of a Join that the server has accepted. The History came before
// the answer, but its handler runs beside this function. A server sends no History to a client that is in the
// room already, so the wait has a bound: the program is in the room then, and does not know the others.
func (c *chat) settle(ctx context.Context, room string, moved chan struct{}) {
	select {
	case <-moved:
	case <-ctx.Done():
	case <-time.After(c.bounds.history):
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.moved == moved && ctx.Err() == nil {
			c.out.Printf("* you are in %s, and the server does not tell who else is", room)
			c.enter(ctx, room, true, nil)
		}
	}
}

// ask sends a Join or a Leave on the connection of ctx. The error is an errNoAnswer when there is no answer in time
// on a connection that goes on.
func (c *chat) ask(ctx context.Context, e socketio.AckEvent[string, struct{}], room string) error {
	bounded, cancel := c.bounds.answer(ctx)
	defer cancel()
	_, err := e.EmitWithAck(bounded, c.cl, room)
	late := errors.Is(err, context.DeadlineExceeded) || errors.Is(err, socketio.ErrAckTimeout) // the bound of the client
	if late && ctx.Err() == nil {
		err = fmt.Errorf("%w the %s of the room %s", errNoAnswer, e.Name(), room)
	}
	return err
}

// members returns the users of the room, the client included, in the order of their nicknames.
func (c *chat) members() []event.User {
	c.mu.Lock()
	defer c.mu.Unlock()
	users := make([]event.User, 0, len(c.users))
	for _, u := range c.users {
		users = append(users, u)
	}
	slices.SortFunc(users, func(a, b event.User) int {
		return cmp.Or(cmp.Compare(a.Nickname, b.Nickname), cmp.Compare(a.ID, b.ID))
	})
	return users
}

// find returns the user of the room with that socket ID or nickname.
func (c *chat) find(name string) (event.User, error) {
	var found []event.User
	for _, u := range c.members() {
		if string(u.ID) == name {
			return u, nil
		}
		if u.Nickname == name {
			found = append(found, u)
		}
	}
	switch len(found) {
	case 0:
		return event.User{}, fmt.Errorf("nobody in the room is called %q", name)
	case 1:
		return found[0], nil
	default:
		return event.User{}, fmt.Errorf("%d users are called %q: use the socket ID that /who shows", len(found), name)
	}
}
