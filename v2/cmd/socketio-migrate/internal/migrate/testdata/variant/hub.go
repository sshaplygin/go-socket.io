// Package variant has a test in the package, so that the tool sees its files twice.
package variant

import socketio "github.com/sshaplygin/go-socket.io" // want `#imports`

func enter(s socketio.Conn, server *socketio.Server, room string) { // want `#conn`
	s.Join(room)              // want `#rooms`
	_ = server.Of("/").Name() // want `#namespaces`
}
