// Package client has the Go client with one namespace.
package client

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"time"

	socketio "github.com/sshaplygin/go-socket.io"                     // want `#imports`
	"github.com/sshaplygin/go-socket.io/client"                       // want `the import path becomes github.com/sshaplygin/go-socket.io/v2/client .A, .*#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport"           // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport/polling"   // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport/websocket" // want `#imports`
)

type message struct {
	Text string `json:"text"`
}

// options stay functions.
func options(level float64, list []transport.Transport) error {
	c, err := client.New("http://127.0.0.1:8000/chat",
		client.WithHeader(http.Header{"Authorization": {"Bearer a"}}),
		client.WithTimeout(time.Second), client.WithReconnectionAttempts(3), client.WithRandomizationFactor(level),
		client.WithWriteBufferSize(64), client.WithMaxMessageSize(1<<20),
		client.WithPerMessageDeflate(false), // want `WithPerMessageDeflate goes away: v2 does not compress .A, .*#client`
		client.WithTransports(&websocket.Transport{}),
		client.WithTransports(polling.Default, websocket.Default), // want `opens the last transport of the list, .* .B, .*#client`
		client.WithTransports(list...),                            // want `opens the last transport of the list, .* .B, .*#client`
	)
	if errors.Is(err, client.ErrEmptyAddr) {
		return err
	}
	return c.Close()
}

// callbacks are setters without an error, in v2 too.
func callbacks(c *client.Client, stopped chan<- string) {
	c.OnConnect(func(conn client.Conn) error { // want `the callback of OnConnect gets a context .A, .*#client` `client.Conn becomes \*client.Client .A, .*#client`
		if conn.ID() == "" || !conn.Connected() { // want `ID returns a socketio.SocketID .A, .*#client`
			return errors.New("not connected")
		}
		conn.Emit("ready") // want `the emit becomes one of a descriptor .* .B, .*#events`
		c.Emit("hello", 1) // want `#events`
		go func() {
			conn.Emit("later", 1) // want `#events`
			c.Emit("any time", 1) // want `#events`
		}()
		return nil
	})
	c.OnDisconnect(func(conn client.Conn, reason string) { // want `the reasons "io server disconnect" and .* .B, .*#client` `#client`
		log.Print(conn.ID())      // want `which is empty here: the connection has ended .B, .*#client`
		conn.Emit("last", reason) // want `v1 dropped it here, and v2 sends it on the next connection .B, .*#events`
		stopped <- reason
		if err := c.Connect(); err != nil { // want `Connect takes a context and returns after the server has accepted the namespace, .* .B, .*#client`
			log.Print(err)
		}
	})
	c.OnError(func(_ client.Conn, err error) { log.Print(err) }) // want `#client` `#client`
	c.OnReconnectAttempt(func(attempt int) {})
	c.OnReconnect(func(attempt int) {})
	c.OnReconnectError(func(err error) {})
	c.OnReconnectFailed(func() { stopped <- "failed" })
	c.OnConnect(nil)
}

// events has the handlers, whose Endpoint is the client.
func events(c *client.Client) error {
	c.OnEvent("text", func(conn client.Conn, text string) { // want `OnEvent becomes a descriptor with the type of the payload .B, .*#events` `client.Conn becomes socketio.Endpoint, .* .A, .*#client`
		if text == "" {
			return
		}
		conn.Emit("reply", message{text}) // want `#events`
	})
	c.OnEvent("value", func(conn client.Conn, m message) string { return conn.ID() + m.Text }) // want `#events` `#client` `the socketio.Endpoint of the handler is the \*client.Client .A, ` `#client`
	c.OnEvent("fail", func(_ client.Conn, m message) error { return errors.New(m.Text) })      // want `an error reaches the client as internal_error .* .B, ` `#client`
	c.OnEvent("two", func(conn client.Conn, a, b int) (int, int) {                             // want `#events` `#client`
		log.Print(conn.ID()) // want `#client`
		return b, a
	})
	c.OnEvent("stop", func(conn client.Conn) { // want `#events` `#client`
		if conn != nil {
			go conn.Close() // want `the socketio.Endpoint of the handler is the \*client.Client .A, `
		}
		conn.Disconnect()                   // want `Disconnect becomes Close: the client has no other namespace .A, .*#client` `#client`
		conn.Volatile().Emit("position", 1) // want `#events` `#client`
		notify(conn, "stopped")             // want `#client`
	})
	c.OnEvent("named", notify) // want `#events`
	return nil
}

// notify is a function that keeps its signature.
func notify(c client.Conn, text string) { // want `client.Conn becomes \*client.Client, which goes on with the next connection, .* .B, .*#client`
	c.Emit("notify", text) // want `#events`
}

// acks has the emits that wait for an answer.
func acks(ctx context.Context, c *client.Client, answers map[string]*client.Client) {
	c.Emit("question", "ready?", func(answer string) { log.Print(answer) }) // want `waits for the acknowledgement in a goroutine, .* .B, .*#acks`
	answers["a"].Emit("ping me", func() {})                                 // want `#acks`
	c.OnConnect(func(conn client.Conn) error {                              // want `#client` `#client`
		conn.Emit("ready", message{"a"}, func(ok bool) { // want `#acks`
			if !ok {
				go conn.Close()
			}
		})
		return nil
	})
}

type bot struct {
	*client.Client
	server *socketio.Server
}

// run connects with the context of the function around it.
func (b *bot) run(ctx context.Context) error {
	b.OnEvent("text", func(_ client.Conn, text string) { // want `#events` `#client`
		b.server.BroadcastToNamespace("/", "text", text) // want `#events` `#namespaces`
	})
	b.server.OnEvent("/", "text", func(s socketio.Conn, text string) { // want `#events` `#conn`
		b.Emit("text", text) // want `#events`
	})
	b.OnError(func(client.Conn, error) { // want `#client` `#client`
		_ = b.Connect() // want `#client`
	})
	if err := b.Connect(); err != nil { // want `#client`
		return err
	}
	return b.Connect() // want `#client`
}

func panics() *client.Client {
	c, err := client.New(os.Args[1])
	if err != nil {
		return nil
	}
	c.OnEvent("text", func(client.Conn, string) {}) // want `v1 could not fail here: return the error instead of the panic .B, .*#events` `#client`
	return c
}

type closer interface{ Close() error }

type sender interface {
	Emit(event string, args ...interface{})
}

// kept has what the tool does not rewrite.
func kept(c *client.Client, compress bool) (sender, error) {
	other, err := client.New("http://127.0.0.1", client.WithPerMessageDeflate(compress)) // want `the tool does not rewrite client.WithPerMessageDeflate: v2 does not compress .C, .*#features-not-carried`
	if errors.Is(err, client.ErrWriteBufferFull) {                                       // want `client.ErrWriteBufferFull: use socketio.ErrWriteBufferFull, .* .C, .*#client`
		return nil, err
	}
	c.OnPing(func() {})                                              // want `client.Client.OnPing: v2 has no callback for the heartbeat.*C, `
	c.Emit("disconnect", "")                                         // want `client.Client.Emit: .* .C, .*#client`
	c.OnEvent("answer", func(conn client.Conn, ack client.AckFunc) { // want `client.Client.OnEvent: .*C, ` `AckFunc: .*C, ` `becomes \*client.Client, .* .B, `
		conn.SetContext(1)                      // want `client.Conn.SetContext: .* .C, .*#client`
		log.Print(conn.URL(), conn.Namespace()) // want `client.Conn.URL: .*C, ` `client.Conn.Namespace: .*C, `
		conn.Compress(true).Emit("a", 1)        // want `client.Conn.Compress: .*C, ` `#events`
	})
	var _ closer = c
	return other, nil // want `the value of v2 for a client.Client does not implement sender: write an adapter .C, .*#client`
}
