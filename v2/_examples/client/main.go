// Command client joins the chat of another example with the Go client: it adds a user, sends a message
// and prints the events of the chat until SIGINT or SIGTERM. When the connection is lost it reconnects.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
)

// The events of the chat are those of chat.go in the other examples. The server acknowledges "new
// message" because it is sent as an AckEvent.
var (
	addUser     = socketio.NewEvent[string]("add user")
	sendMessage = socketio.NewAckEvent[string, struct{}]("new message")
	loggedIn    = socketio.NewEvent[login]("login")
)

// login is the answer to "add user".
type login struct {
	NumUsers int `json:"numUsers"`
}

func main() {
	addr := flag.String("addr", "http://127.0.0.1:8000", "address of the server; its path is the namespace")
	name := flag.String("name", "go-client", "name of the user")
	text := flag.String("message", "hello from the Go client", "message to send, none when empty")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Stdout, *addr, *name, *text); err != nil {
		panic(err)
	}
}

// run stays in the chat until ctx is done, which is no error, or the server ends the client.
func run(ctx context.Context, w io.Writer, addr, name, text string, opts ...client.Option) error {
	cl, err := client.New(addr, opts...)
	if err != nil {
		return err
	}
	// Close sends the DISCONNECT in the background, so the server can see the end of the program first.
	// For the chat the user has left in both cases.
	defer func() { _ = cl.Close() }()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	out := log.New(w, "", 0) // the callbacks of a reconnection run beside the others

	// ended gets the end of each connection, with an error when the client does not reconnect.
	ended := make(chan error)
	end := func(err error) {
		select {
		case ended <- err:
		case <-ctx.Done():
		}
	}
	// Each connection is another socket for the server, so OnConnect adds the user every time.
	cl.OnConnect(func(conn context.Context, cl *client.Client) error {
		out.Printf("connected: %s", cl.ID())
		err := addUser.Emit(conn, cl, name)
		if err != nil && conn.Err() == nil { // not lost meanwhile: the error closes the client
			end(err)
		}
		return err
	})
	cl.OnDisconnect(func(_ context.Context, _ *client.Client, reason string) {
		out.Printf("disconnected: %s", reason)
		if reason == socketio.DisconnectReasonServerDisconnect {
			end(errors.New("the server has disconnected the client"))
		} else {
			end(nil)
		}
	})
	cl.OnError(func(_ context.Context, _ *client.Client, err error) {
		if !errors.As(err, new(*socketio.ConnectError)) { // Connect returns a rejection too
			out.Printf("error: %v", err)
		}
	})
	cl.OnReconnectAttempt(func(attempt int) { out.Printf("reconnecting, attempt %d", attempt) })
	cl.OnReconnectError(func(err error) { out.Printf("not reconnected: %v", err) })

	sent := text == ""
	err = loggedIn.HandleClient(cl, func(ctx context.Context, to socketio.Endpoint, l login) error {
		out.Printf("login: %d in the chat", l.NumUsers)
		if sent {
			return nil
		}
		// The acknowledgement tells that the server has handled the message. Without it the message is
		// sent again after the next login.
		if _, err := sendMessage.EmitWithAck(ctx, to, text); err != nil {
			return err
		}
		sent = true
		out.Printf("sent: %s", text)
		return nil
	})
	if err != nil {
		return err
	}
	for _, event := range []string{"user joined", "user left", "new message", "typing", "stop typing"} {
		err := socketio.NewEvent[json.RawMessage](event).HandleClient(cl,
			func(_ context.Context, _ socketio.Endpoint, data json.RawMessage) error {
				out.Printf("%s: %s", event, data)
				return nil
			})
		if err != nil {
			return err
		}
	}

	for {
		// Connect returns when the server has accepted or rejected the client. The first call dials; a
		// later one waits for the reconnection, which can be rejected too.
		if err := cl.Connect(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			var rejected *socketio.ConnectError
			if errors.As(err, &rejected) {
				out.Printf("rejected: %s", rejected.Message) // rejected.Data has what else the server tells
			}
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case err := <-ended:
			if err != nil {
				return err
			}
		}
	}
}
