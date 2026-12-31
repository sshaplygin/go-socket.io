// Package emits has the ways to send an event.
package emits

import (
	"context"
	"net/http"
	"time"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
	"github.com/sshaplygin/go-socket.io/parser"   // want `does not rewrite package parser of v1 .C, .*#imports`
)

type message struct{ Text string }

func values(s socketio.Conn, m *message, list []interface{}, err error) { // want `#conn`
	s.Emit("none")                                       // want `the emit becomes one of a descriptor with the type of the value .B, .*#events`
	s.Emit("text", "a")                                  // want `#events`
	s.Emit("number", 1.5)                                // want `#events`
	s.Emit("pointer", m)                                 // want `#events`
	s.Emit("two", m.Text, time.Second)                   // want `#events`
	s.Emit("header", http.Header{}, []*http.Cookie(nil)) // want `#events`
	s.Send("a")                                          // want `#events`
	s.Emit("three", 1, 2, 3)                             // want `more than two values .* .B, `
	s.Emit("list", list...)                              // want `more than two values .* .B, `
	s.Emit("interface", err)                             // want `write the type of the value, .* .B, `
	s.Emit("null", nil)                                  // want `write the type of the value, .* .B, `
	defer s.Emit("last", "a")                            // want `#events`
}

func generic[T any](s socketio.Conn, value T) { s.Emit("value", value) } // want `#events` `#conn`

// broadcasts has the errors that v1 returned.
func broadcasts(ctx context.Context, server *socketio.Server, s socketio.Conn, room string) error { // want `#conn`
	s.To(room).Emit("discarded", 1)          // want `#rooms` `#events`
	_ = s.To(room, s.ID()).Emit("blank", 1)  // want `#rooms` `#events`
	err := s.Broadcast().Emit("assigned", 1) // want `Broadcast becomes To without rooms .A, ` `#events`
	if err != nil {
		return err
	}
	if err := s.To(room).Except("a").Emit("checked", 1); err != nil { // want `#rooms` `#rooms` `#events`
		return err
	}
	var last = s.To(room).Volatile().Emit("variable", 1) // want `#rooms` `#events`
	go s.To(room).Local().Emit("started")                // want `#rooms` `#events`
	if last != nil {
		return s.To(room).Emit("returned", 1) // want `#rooms` `#events`
	}
	nsp := server.Of("/")                                   // want `#namespaces`
	_ = nsp.Emit("all", 1)                                  // want `#events`
	_ = nsp.Volatile().Emit("position", 1)                  // want `Volatile belongs to the selection of a broadcast .A, ` `#events`
	_ = nsp.Local().Send(1)                                 // want `Local belongs to .*A, ` `#events`
	server.BroadcastToNamespace("/", "all", "a")            // want `#events`
	server.BroadcastToRoom("/", room, "some", "a")          // want `#events`
	if !server.BroadcastToRoom("/news", "a", "some", "a") { // want `the value is false for an error of the broadcast .B, ` `#namespaces`
		return nil
	}
	return nil
}

func volatile(s socketio.Conn) { // want `#conn`
	s.Volatile().Emit("position", 1)     // want `#events`
	_ = s.Volatile().Emit("position", 1) // want `#events`
	v := s.Volatile()
	if err := v.Emit("position", 1); err != nil { // want `#events`
		s.Close()
	}
	all := s.To("a").Volatile()       // want `#rooms`
	_ = all.Emit("position", 1)       // want `#events`
	v.Emit("ask", 1, func(string) {}) // want `#acks`
}

type session struct {
	socketio.Conn               // want `#conn`
	peer          socketio.Conn // want `#conn`
}

func (s *session) send() {
	s.Emit("embedded", 1)   // want `#events`
	s.Conn.Emit("field", 1) // want `#conn` `#events`
	s.peer.Emit("peer", 1)  // want `#events`
}

// acks has the callbacks for an answer, which wait in a goroutine.
func acks(ctx context.Context, s *session, conns []socketio.Conn, answered func(int)) { // want `#conn`
	s.peer.Emit("none", func() {})                             // want `waits for the acknowledgement in a goroutine, .* .B, .*#acks`
	s.Emit("answer", "a", func(text string) { println(text) }) // want `#acks`
	count := 0
	for i, conn := range conns {
		conn.Emit("count", i, answered)                      // want `#acks`
		conn.Emit("two", count, i, func(a int, b *message) { // want `#acks`
			result := count
			println(result, a, b.Text)
		})
		count++
	}
	conns[0].Emit("made", nil, handler("a")) // want `write the type of the value, .* .B, `
}

func handler(name string) func(int) { return func(int) {} }

// contexts has every place of a context.
func contexts(ctx context.Context, server *socketio.Server) error {
	server.OnConnect("/", func(s socketio.Conn) error { // want `#callbacks` `#namespaces` `#conn`
		s.Emit("in the callback", 1)                            // want `#events`
		s.Emit("asked", 1, func(int) { s.Emit("answered", 1) }) // want `#acks` `#events`
		go func() {
			s.Emit("later", 1)             // want `#events`
			s.Broadcast().Emit("later", 1) // want `#rooms` `#events`
		}()
		return nil
	})
	server.OnEvent("/", "event", func(s socketio.Conn) { // want `#events` `#conn`
		time.AfterFunc(time.Second, func() { s.Emit("later", 1) }) // want `#events`
		run(func(ctx context.Context) { s.Emit("shadowed", 1) })   // want `#events`
	})
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		server.BroadcastToNamespace("/", "request", 1) // want `#events`
	})
	return nil
}

func run(func(context.Context)) {}

func noContext(server *socketio.Server, s socketio.Conn) error { // want `#conn`
	s.Emit("socket", 1)                         // want `#events`
	s.To("a").Emit("room", 1)                   // want `#rooms` `#events`
	server.BroadcastToRoom("/", "a", "room", 1) // want `#events` `#namespaces`
	return nil
}

// kept has the emits that the tool does not rewrite.
func kept(s socketio.Conn, b parser.Buffer, values func() (string, int)) { // want `#conn`
	s.Emit("file", b)                        // want `the tool does not rewrite socketio.Conn.Emit: write the descriptor yourself .*C, .*#events`
	s.Emit("many", 1, func(a, b, c int) {})  // want `Emit.*C, `
	s.Emit("connect")                        // want `Emit.*C, `
	s.To("a").Emit("ask", func() {})         // want `#rooms` `Emitter.Emit.*C, `
	s.Volatile().To("a").Emit("position", 1) // want `Emitter.To.*C, ` `#events`
	s.Compress(false).Emit("plain", 1)       // want `Compress.*C, ` `#events`
}
