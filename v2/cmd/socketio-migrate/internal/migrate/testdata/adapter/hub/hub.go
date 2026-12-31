// Package hub has the connections of an application behind an interface.
package hub

// Wire is what the hub needs of a connection.
type Wire interface {
	Emit(string, ...interface{})
	Join(...string)
	Leave(string)
	Close() error
}

type Hub struct{ wires map[Wire]bool }

func (h *Hub) Add(w Wire) { h.wires[w] = true }
