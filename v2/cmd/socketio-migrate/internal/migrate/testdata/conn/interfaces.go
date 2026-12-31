package conn

import socketio "github.com/sshaplygin/go-socket.io" // want `#imports`

type wire interface {
	ID() string
	Join(rooms ...string)
}

type extended interface {
	socketio.Conn // want `C, .*#conn`
	Name() string
}

type own socketio.Conn // want `C, .*#conn`

type mock struct{ socketio.Conn } // want `A, .*#conn`

func useWire(wire) {}

func use(socketio.Conn) {} // want `A, .*#conn`

func generic[T socketio.Conn](T) {} // want `C, .*#conn`

func constrained[T wire](T) {}

func convert(s socketio.Conn, e extended) wire { // want `A, .*#conn`
	useWire(s)        // want `does not implement wire: the adapter socketioMigrateWireAdapter does. .* .B, .*#adapter`
	list := []wire{s} // want `Write the namespace of the socket .B, `
	list[0] = s       // want `Write the namespace of the socket .B, `
	use(mock{s})      // want `which mock cannot stand for .C, .*#conn`
	constrained(s)    // want `does not satisfy wire .C, .*#conn`
	e.Join(e.Name())  // want `does not rewrite socketio.Conn.Join of an interface .C, .*#mapping`
	use(nil)
	return s // want `Write the namespace of the socket .B, `
}
