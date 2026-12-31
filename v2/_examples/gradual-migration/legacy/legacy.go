// Package legacy is the server on go-socket.io v1, for socket.io-client 1.x and 2.x. It is the code that
// the application had before the migration, in a package of its own: socketio-migrate rewrites a package
// in place and must not be run on this one. When no client is left, the package is deleted.
package legacy

import (
	"context"
	"errors"

	socketio "github.com/sshaplygin/go-socket.io"

	"github.com/sshaplygin/go-socket.io/v2/_examples/gradual-migration/chat"
)

// Server is a chat.Server and an http.Handler.
type Server struct {
	*socketio.Server
	served chan error
}

// New returns a server that is running.
func New(c *chat.Chat) *Server {
	s := &Server{Server: socketio.NewServer(), served: make(chan error, 1)}
	s.OnEvent("/", "message", func(conn socketio.Conn, text string) chat.Receipt {
		c.Post(context.Background(), chat.Message{From: conn.ID(), Text: text})
		return chat.Receipt{Server: "v1", Online: c.Online()}
	})
	go func() { s.served <- s.Serve() }()
	return s
}

// Broadcast sends m to the clients of this server.
func (s *Server) Broadcast(_ context.Context, m chat.Message) {
	s.BroadcastToNamespace("/", "message", m)
}

// Close ends the server. It is called once.
func (s *Server) Close() error {
	return errors.Join(s.Server.Close(), <-s.served)
}
