package contexts

import socketio "github.com/sshaplygin/go-socket.io" // want `#imports`

func added(server *socketio.Server) error {
	context := server.Of("/") // want `#namespaces`
	_ = context.Name()
	return nil
}
