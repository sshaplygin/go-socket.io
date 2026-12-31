package adapter

import (
	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`

	"example.com/app/adapter/hub"
)

type sender interface {
	Send(...interface{})
}

type emitter interface {
	To(...string) socketio.Emitter // want `the tool does not rewrite socketio.Emitter.*C, `
}

func kept(s socketio.Conn, w hub.Wire) { // want `#conn`
	var _ sender = s                       // want `the adapter socketioMigrateSenderAdapter does.*B, `
	var _ emitter = s                      // want `does not implement emitter: write an adapter .C, .*#conn`
	var _ interface{ Join(...string) } = s // want `write an adapter.*C, `
	if s, ok := w.(socketio.Conn); ok {    // want `A, .*#conn` `does not implement hub.Wire, whose value is no socket.*C, `
		s.Close()
	}
}
