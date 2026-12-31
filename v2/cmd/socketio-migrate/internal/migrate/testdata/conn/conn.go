// Package conn has the places of the type Conn.
package conn

import (
	"fmt"
	"io"
	"sync"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

type hub struct {
	mu    sync.Mutex
	users map[socketio.Conn]string // want `A, .*#conn`
	last  *socketio.Conn           // want `A, .*#conn`
}

type player struct {
	socketio.Conn // want `A, .*#conn`
	score         int
}

// Connection keeps its name.
type Connection = socketio.Conn // want `A, .*#conn`

type aliased struct{ Connection }

func (h *hub) add(s socketio.Conn, name string) { // want `A, .*#conn`
	h.mu.Lock()
	defer h.mu.Unlock()
	h.users[s] = name
	h.last = &s
}

func (h *hub) find(name string) (socketio.Conn, bool) { // want `A, .*#conn`
	for s, user := range h.users {
		if user == name {
			return s, true
		}
	}
	return nil, false
}

func newPlayer(s socketio.Conn) *player { // want `A, .*#conn`
	p := &player{Conn: s} // want `the field of the embedded socketio.Conn becomes Socket`
	p.Disconnect()        // want `A, .*#conn`
	defer p.Disconnect()
	if p.Conn == nil || (aliased{s}).Connection == nil { // want `the field of the embedded`
		return nil
	}
	return p
}

func inspect(v any) (io.Closer, string) {
	switch v := v.(type) {
	case socketio.Conn: // want `A, .*#conn`
		u := v.URL()
		return v, fmt.Sprint(v.Connected(), u.Path, v.RemoteAddr(), v.LocalAddr(), v.RemoteHeader().Get("Host"), v.Handshake().Address)
	}
	s, _ := v.(socketio.Conn)                      // want `A, .*#conn`
	return socketio.Conn(s), fmt.Sprint(s.Close()) // want `A, .*#conn`
}

func each(list []socketio.Conn, visit func(socketio.Conn) error) (err error) { // want `A, .*#conn` `A, .*#conn`
	for _, s := range list {
		if err = visit(s); err != nil {
			return err
		}
	}
	return nil
}

var closeConn = socketio.Conn.Close // want `A, .*#conn`
