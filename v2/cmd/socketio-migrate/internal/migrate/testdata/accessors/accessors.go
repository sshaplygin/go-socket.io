// Package accessors has the data and the rooms of a socket and the counts of a server.
package accessors

import (
	"fmt"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

type user struct{ name string }

func data(s socketio.Conn) string { // want `#conn`
	if s.Context() == nil { // want `Context becomes Data .A, .*#data`
		s.SetContext(&user{}) // want `SetContext becomes SetData .A, `
	}
	if u, ok := s.Context().(*user); ok { // want `Context becomes Data .A, `
		return u.name
	}
	u := s.Context().(*user)               // want `another type gives the zero value here, where v1 had a panic .B, `
	var v, ok = s.Context().(fmt.Stringer) // want `Context becomes Data .A, `
	value := s.Context()                   // want `Context becomes Data .A, `
	switch value := s.Context().(type) {   // want `Context becomes Data .A, `
	case string:
		return value
	}
	s.SetContext(nil)                                            // want `#data`
	return fmt.Sprint(u, v, ok, value, s.Context().(*user).name) // want `B, .*#data`
}

type session struct{ socketio.Conn } // want `#conn`

func (s session) user() (*user, bool) {
	u, ok := s.Context().(*user) // want `#data`
	return u, ok
}

func rooms(s socketio.Conn) []string { // want `#conn`
	if len(s.Rooms()) > 1 { // want `Rooms returns values of type socketio.Room .A, `
		s.LeaveAll() // want `LeaveAll returns an error, .* .A, `
	}
	for _, room := range s.Rooms() { // want `#rooms`
		s.Leave(room) // want `#rooms`
	}
	return s.Rooms() // want `#rooms`
}

func counts(server *socketio.Server, s socketio.Conn, room string) error { // want `#conn`
	n := server.RoomLen("/", room)       // want `RoomLen takes a context .* .A, ` `#namespaces`
	n = server.RoomLen("/", "a")         // want `#rooms`
	server.RoomLen("/", "a")             // want `#rooms`
	if server.RoomLen("/", s.ID()) > n { // want `#rooms` `#rooms`
		return fmt.Errorf("%d of %d", server.RoomLen("/", room), server.Count()) // want `#rooms`
	}
	return nil
}

type app struct{ server *socketio.Server }

func (a *app) current() *socketio.Server { return a.server }

// alone has namespaces that cannot share a variable.
func (a *app) alone(s socketio.Conn) int { // want `#conn`
	return a.current().RoomLen("/", "a") // want `#rooms` `the namespace becomes the result of Server.Namespace; v1 could not fail here.*B, `
}

func names(server *socketio.Server) error {
	server.Of("/chat").OnEvent("where", func(s socketio.Conn, room string) string { // want `#events` `#namespaces` `#conn`
		n := server.RoomLen(s.Namespace(), room) // want `#rooms` `#namespaces`
		return fmt.Sprint(s.Namespace(), n)      // want `Namespace becomes the name .* .A, `
	})
	chat := server.Of("/chat")                                                  // want `#namespaces`
	chat.OnEvent("name", func(s socketio.Conn) string { return s.Namespace() }) // want `#events` `#conn` `#namespaces`
	return nil
}

// kept has the accessors that the tool does not rewrite.
func kept(server *socketio.Server, s socketio.Conn) { // want `#conn`
	fmt.Println(s.Namespace())     // want `the tool does not rewrite socketio.Conn.Namespace .C, .*#mapping`
	fmt.Println(server.Rooms("/")) // want `socketio.Server.Rooms .C, `
	context := s.Context           // want `socketio.Conn.Context, and v2 uses the name in another way .C, `
	fmt.Println(context())         // follows
}
