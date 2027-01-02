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

// errQuit is the result of /quit.
var errQuit = errors.New("quit")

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

type chat struct {
	cl  *client.Client
	out *log.Logger // of a terminal

	entered chan struct{} // closed when the server has answered the first Join
	once    sync.Once

	mu    sync.Mutex // the handlers of the events run beside the commands
	room  string     // that of the last History
	users map[socketio.SocketID]event.User
}

// run is in the chat until ctx is done, the input ends, or the server refuses or disconnects the client.
// When the connection is lost, the client connects again and returns to the room.
func run(ctx context.Context, in io.Reader, out io.Writer, addr, nickname, room string) error {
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
	c := &chat{cl: cl, out: log.New(terminal{out}, "", 0), entered: make(chan struct{}), room: room}
	if err := c.handle(end); err != nil {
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
	case <-c.entered:
	case <-ctx.Done():
		return cause()
	}

	// Reading the terminal cannot be stopped, so this goroutine can outlive run.
	lines := make(chan string)
	go func() {
		defer close(lines)
		for input := bufio.NewScanner(in); input.Scan(); {
			select {
			case lines <- input.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	for {
		select {
		case line, more := <-lines:
			if !more {
				return nil
			}
			if err := c.command(ctx, line); errors.Is(err, errQuit) {
				return nil
			} else if err != nil && ctx.Err() == nil {
				c.out.Printf("* %v", err)
			}
		case <-ctx.Done():
			return cause()
		}
	}
}

func (c *chat) current() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.room
}

// handle registers the functions of the client. end ends the program.
func (c *chat) handle(end context.CancelCauseFunc) error {
	c.cl.OnConnect(func(ctx context.Context, cl *client.Client) error {
		c.out.Printf("* connected as %s", cl.ID())
		_, err := event.Join.EmitWithAck(ctx, cl, c.current())
		if ctx.Err() == nil { // otherwise the client connects again
			c.once.Do(func() { close(c.entered) })
		}
		if refused := new(socketio.AckError); errors.As(err, &refused) { // the user can go to another room
			c.out.Printf("* not in %s: %s", c.current(), refused.Message)
			return nil
		}
		return err
	})
	c.cl.OnDisconnect(func(_ context.Context, _ *client.Client, reason string) {
		c.out.Printf("* disconnected: %s", reason)
		if reason == socketio.DisconnectReasonServerDisconnect { // the client does not connect again
			end(errors.New("the server has disconnected the client"))
		}
	})
	c.cl.OnError(func(_ context.Context, _ *client.Client, err error) {
		if errors.As(err, new(*socketio.ConnectError)) { // after a reconnection; Connect returns it too
			end(err)
			return
		}
		c.out.Printf("* error: %v", err)
	})
	return errors.Join(
		event.History.HandleClient(c.cl, func(_ context.Context, _ socketio.Endpoint, h event.RoomHistory) error {
			c.mu.Lock()
			c.room = h.Room
			c.users = map[socketio.SocketID]event.User{}
			for _, u := range h.Members {
				c.users[u.ID] = u
			}
			c.mu.Unlock()
			for _, m := range h.Messages {
				c.print("", m)
			}
			c.out.Printf("* you are in %s with %d others", h.Room, len(h.Members)-1)
			return nil
		}),
		event.Presence.HandleClient(c.cl, func(_ context.Context, _ socketio.Endpoint, p event.RoomPresence) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			if p.Room != c.room { // the one that the client leaves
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
			if m.Room == c.current() {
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
func (c *chat) command(ctx context.Context, line string) error {
	line = strings.TrimSpace(line)
	name, rest, _ := strings.Cut(line, " ")
	rest = strings.TrimSpace(rest)
	switch {
	case line == "":
		return nil
	case !strings.HasPrefix(line, "/"):
		return c.sent(event.Message.EmitWithAck(ctx, c.cl, event.Post{Room: c.current(), Text: line}))
	case name == "/join":
		return c.join(ctx, rest)
	case name == "/who":
		for _, u := range c.members() {
			c.out.Printf("* %s %s", u.ID, u.Nickname)
		}
		return nil
	case name == "/to":
		to, text, _ := strings.Cut(rest, " ")
		u, err := c.find(to)
		if err != nil {
			return err
		}
		return c.sent(event.Direct.EmitWithAck(ctx, c.cl, event.DirectPost{To: u.ID, Text: text}))
	case name == "/image":
		data, err := os.ReadFile(rest)
		if err != nil {
			return err
		}
		if len(data) > event.MaxImageSize {
			return errors.New("the image is larger than 512 KiB")
		}
		image := &event.Image{Name: filepath.Base(rest), Data: data}
		return c.sent(event.Message.EmitWithAck(ctx, c.cl, event.Post{Room: c.current(), Image: image}))
	case name == "/quit":
		return errQuit
	default:
		for line := range strings.Lines(help) {
			c.out.Print(line)
		}
		return nil
	}
}

func (c *chat) sent(r event.Receipt, err error) error {
	if err == nil {
		c.out.Printf("* sent at %s", r.Time.Local().Format(time.TimeOnly))
	}
	return err
}

func (c *chat) join(ctx context.Context, room string) error {
	old := c.current()
	if room == old {
		return nil
	}
	if _, err := event.Join.EmitWithAck(ctx, c.cl, room); err != nil { // the History comes before the answer
		return err
	}
	_, err := event.Leave.EmitWithAck(ctx, c.cl, old)
	if refused := new(socketio.AckError); errors.As(err, &refused) && refused.Code == event.CodeNotMember {
		return nil // the server had refused the old room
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
