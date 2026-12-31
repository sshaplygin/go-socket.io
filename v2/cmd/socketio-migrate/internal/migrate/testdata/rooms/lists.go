package rooms

import socketio "github.com/sshaplygin/go-socket.io" // want `#imports`

func pair() (string, string) { return "a", "b" }

func enterAll(s socketio.Conn, nsp *socketio.ServerNamespace, list []string) { // want `#conn` `#namespaces`
	s.Join(list...)     // want `convert the \[\]string to \[\]socketio.Room in place of TODO_socketio_migrate_rooms .B, .*#rooms`
	s.Join(pair())      // want `B, .*#rooms`
	_ = nsp.To(list...) // want `B, .*#rooms`
	enter := s.Join     // want `C, .*#mapping`
	enter(lobby)
}
