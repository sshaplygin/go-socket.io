// Package clientsockets has the Go client with several namespaces.
package clientsockets

import (
	"log"

	"github.com/sshaplygin/go-socket.io/client" // want `#imports`
)

func run() error {
	c, err := client.New("http://127.0.0.1:8000")
	if err != nil {
		return err
	}
	news := c.Socket("/news")                     // want `a socket needs its own Connect: Client.Connect of v2 connects the namespace of the address only .B, .*#client`
	news.OnConnect(func(conn client.Conn) error { // want `the callback of OnConnect gets a context .A, .*#client` `client.Conn becomes \*client.Socket .A, .*#client`
		conn.Emit("hello", conn.Namespace(), news.ID()) // want `#events` `Namespace of a socket becomes Name .A, .*#client` `#client`
		log.Print(news.Namespace(), news.Connected())   // want `#client`
		return nil
	})
	news.OnDisconnect(func(client.Conn, string) {})                       // want `#client` `#client`
	news.OnError(func(conn client.Conn, err error) {})                    // want `#client` `#client`
	news.OnEvent("headline", func(conn client.Conn, text string) string { // want `#events` `#client`
		conn.Disconnect() // want `Disconnect returns an error, .* .A, .*#client` `the \*client.Socket .A, `
		return text
	})
	c.OnEvent("text", func(conn client.Conn, text string) { conn.Emit("reply", text) }) // want `#events` `#client` `#events`
	news.Send("a")                                                                      // want `#events`
	news.Emit("sum", 1, 2, func(sum int) { log.Print(sum) })                            // want `#acks`
	if err := news.Connect(); err != nil {                                              // want `Connect takes a context .* .B, .*#client`
		return err
	}
	defer c.Close()
	return news.Close() // want `Close of a socket becomes Disconnect .A, .*#client`
}

// kept has what the tool does not rewrite.
func kept(c *client.Client) {
	c.Socket("/news?token=a")                                                            // want `client.Client.Socket, and v2 uses the name in another way: a namespace has no query: .* .C, .*#client`
	c.OnConnect(func(conn client.Conn) error { conn.Disconnect(); return conn.Close() }) // want `#client` `#client` `client.Conn.Disconnect: use Client.Close, .*C, `
	news := c.Socket("/news")                                                            // want `#client`
	news.OnConnect(func(conn client.Conn) error { return conn.Close() })                 // want `#client` `#client` `client.Conn.Close, and v2 uses .*: a socket has Disconnect .*C, `
	off := news.On("text", func(conn client.Conn, text string) {})                       // want `client.Socket.On: v2 has one handler for each event: .*C, ` `client.Conn can be the client or a socket .* .C, .*#client`
	off()
}

type session struct {
	client.Conn // want `client.Conn has no counterpart in v2 that can be embedded .C, .*#client`
}

func (s session) send() { s.Emit("a", 1) } // want `#events`
