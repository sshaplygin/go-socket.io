// Package chat is the logic of the application. It is shared by the servers of both versions, so it takes
// neither a v1 Conn nor a v2 *Socket.
package chat

import "context"

// Message is what a client gets.
type Message struct {
	From string `json:"from"` // the ID of the socket that sent it
	Text string `json:"text"`
}

// Receipt is the acknowledgement of a message.
type Receipt struct {
	Server string `json:"server"` // the version of the server that took the message
	Online int    `json:"online"` // the clients of both servers
}

// Server is a Socket.IO server with some of the clients.
type Server interface {
	Broadcast(ctx context.Context, m Message)
	Count() int
}

// Chat joins the clients of its servers.
type Chat struct {
	servers []Server
}

// Add adds a server. It is called before the first request is served.
func (c *Chat) Add(s Server) { c.servers = append(c.servers, s) }

// Post sends m to the clients of every server. Each client is connected to one of them and gets one copy.
func (c *Chat) Post(ctx context.Context, m Message) {
	for _, s := range c.servers {
		s.Broadcast(ctx, m)
	}
}

// Online returns the number of the clients of all servers.
func (c *Chat) Online() int {
	n := 0
	for _, s := range c.servers {
		n += s.Count()
	}
	return n
}
