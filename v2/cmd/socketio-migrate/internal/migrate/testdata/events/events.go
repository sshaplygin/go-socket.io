// Package events has the event handlers.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

type message struct {
	Text string `json:"text"`
}

func literals(server *socketio.Server) error {
	server.OnEvent("/", "none", func(s socketio.Conn, m message) { // want `OnEvent becomes a descriptor with the type of the payload .B, .*#events` `#namespaces` `#conn`
		if m.Text == "" {
			return
		}
		s.Join(m.Text) // want `#rooms`
	})
	server.OnEvent("/", "value", func(s socketio.Conn, m message) string { // want `B, .*#events` `#conn`
		if m.Text == "" {
			return s.ID() // want `#rooms`
		}
		later := func() string { return "a" }
		return later()
	})
	server.OnEvent("/", "named", func(_ socketio.Conn, m *message) (n int) { n = len(m.Text); return }) // want `#events` `#conn`
	server.OnEvent("/", "empty", func(socketio.Conn) {})                                                // want `#events` `#conn`
	server.OnEvent("/", "health", func(s socketio.Conn) string { return "pong" })                       // want `#events` `#conn`
	server.OnEvent("/", "two", func(s socketio.Conn, room, text string) { fmt.Println(text) })          // want `#events` `#conn`
	server.OnEvent("/", "types", func(s socketio.Conn, n int, list []message) []message {               // want `#events` `#conn`
		return list[:n]
	})
	server.OnEvent("/", "unnamed", func(socketio.Conn, int, string) bool { return true }) // want `#events` `#conn`
	server.OnEvent("/", "sleep", func(s socketio.Conn) { time.Sleep(1); panic("end") })   // want `#events` `#conn`
	return nil
}

func results(server *socketio.Server) error {
	server.OnEvent("/", "fail", func(s socketio.Conn, m message) error { // want `an error reaches the client as internal_error without its text .B, ` `#namespaces` `#conn`
		if m.Text == "" {
			return errors.New("no text")
		}
		return nil
	})
	server.OnEvent("/", "error", func(s socketio.Conn, m message) {})              // want `the tool does not rewrite socketio.Server.OnEvent .C, ` `#conn`
	server.OnEvent("/", "both", func(s socketio.Conn, m message) (string, error) { // want `an acknowledgement has the value or the error, not both .B, ` `#conn`
		return m.Text, nil
	})
	server.OnEvent("/", "values", func(s socketio.Conn, m message) (string, int) { // want `#events` `#conn`
		return m.Text, len(m.Text)
	})
	return nil
}

// opaque has payloads of type interface{}, which arrive as JSON.
func opaque(server *socketio.Server) error {
	server.OnEvent("/", "echo", func(s socketio.Conn, value interface{}) interface{} { // want `#events` `#namespaces` `#conn`
		if value == nil {
			return nil
		}
		raw, _ := json.Marshal(value)
		s.Emit("size", len(raw)) // want `#events`
		s.Emit("echo", value)    // want `#events`
		return value
	})
	server.OnEvent("/", "pair", func(s socketio.Conn, first string, second interface{}) { // want `#events` `#conn`
		s.Emit("pair", second) // want `#events`
	})
	server.OnEvent("/", "last", func(s socketio.Conn, a, b int) { fmt.Println(a); fmt.Println(b) }) // want `#events` `#conn`
	return nil
}

type app struct {
	handlers map[string]func(socketio.Conn, string) string // want `#conn`
}

func (a *app) say(s socketio.Conn, text string) string { return text } // want `#conn`

func (a *app) store(s socketio.Conn, room string, value interface{}) error { return nil } // want `#conn`

func (a *app) stop(socketio.Conn) {} // want `#conn`

func (a *app) split(s socketio.Conn, text string) (string, int) { return text, 0 } // want `#conn`

func (a *app) check(s socketio.Conn, m message) (bool, error) { return true, nil } // want `#conn`

// functions registers functions that keep their signature.
func (a *app) functions(server *socketio.Server) error {
	server.OnEvent("/", "say", a.say)     // want `#events` `#namespaces`
	server.OnEvent("/", "store", a.store) // want `#events`
	server.OnEvent("/", "stop", a.stop)   // want `#events`
	server.OnEvent("/", "split", a.split) // want `#events`
	server.OnEvent("/", "check", a.check) // want `#events`
	for name, handler := range a.handlers {
		server.OnEvent("/", name, handler) // want `#events`
	}
	return nil
}

// kept has handlers that the tool does not rewrite.
func kept(server *socketio.Server, handler interface{}) {
	server.OnEvent("/", "three", func(s socketio.Conn, a, b, c int) {})                      // want `the tool does not rewrite socketio.Server.OnEvent .C, ` `#conn`
	server.OnEvent("/", "list", func(s socketio.Conn, list ...string) {})                    // want `OnEvent .C, ` `#conn`
	server.OnEvent("/", "ack", func(s socketio.Conn, ack socketio.AckFunc) { ack() })        // want `OnEvent .C, ` `AckFunc .C, ` `#conn`
	server.OnEvent("/", "disconnecting", func(s socketio.Conn, reason string) {})            // want `OnEvent .C, ` `#conn`
	server.OnEvent("/", "any", handler)                                                      // want `OnEvent .C, `
	server.OnEvent("/", "text", func(s socketio.Conn, v interface{}) { fmt.Print(v.(int)) }) // want `OnEvent .C, ` `#conn`
	server.OnEvent("/", "kind", func(s socketio.Conn, v interface{}) {                       // want `OnEvent .C, ` `#conn`
		switch v.(type) {
		case string:
			s.Emit("text") // want `#events`
		}
	})
}
