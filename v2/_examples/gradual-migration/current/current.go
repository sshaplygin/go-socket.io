// Package current is the server on go-socket.io v2, for socket.io-client 3.x and 4.x.
package current

import (
	"context"
	"errors"

	socketio "github.com/sshaplygin/go-socket.io/v2"

	"github.com/sshaplygin/go-socket.io/v2/_examples/gradual-migration/chat"
)

var (
	// PlainAck acknowledges as v1 does, so a page keeps its callbacks when it changes to
	// socket.io-client 4.
	message = socketio.NewAckEvent[string, chat.Receipt]("message").PlainAck() // from a client
	posted  = socketio.NewEvent[chat.Message]("message")                       // to the clients
)

// Server is a chat.Server and an http.Handler.
type Server struct {
	*socketio.Server
	nsp *socketio.Namespace
}

// New returns a server that is running.
func New(ctx context.Context, c *chat.Chat) (*Server, error) {
	// The server of package legacy accepts the pages of every origin and this one only those of its own.
	// Pages of other origins need CheckOrigin of the transports before they move, as in gin-cors.
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		return nil, err
	}
	nsp, err := srv.Namespace(ctx, "/")
	if err == nil {
		err = message.Handle(nsp, func(ctx context.Context, s *socketio.Socket, text string) (chat.Receipt, error) {
			// ctx ends when s leaves, and the others get the message all the same.
			c.Post(context.WithoutCancel(ctx), chat.Message{From: string(s.ID()), Text: text})
			return chat.Receipt{Server: "v2", Online: c.Online()}, nil
		})
	}
	if err != nil {
		return nil, errors.Join(err, srv.Close())
	}
	return &Server{Server: srv, nsp: nsp}, nil
}

// Broadcast sends m to the clients of this server.
func (s *Server) Broadcast(ctx context.Context, m chat.Message) {
	// The error names the recipients that have left or read too slowly.
	_, _ = posted.EmitTo(ctx, s.nsp.To(), m)
}
