// Package rooms has the operations with rooms and IDs.
package rooms

import (
	"fmt"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

const (
	lobby              = "lobby"
	typedLobby  string = "typed"
	lobbyPrefix        = lobby + ":"
)

func enter(s socketio.Conn, game string) { // want `#conn`
	s.Join(lobby)                                                    // want `Join takes values of type socketio.Room and returns an error, which v1 did not have .A, .*#rooms`
	s.Join("a", lobbyPrefix+"b", game, typedLobby, lobbyPrefix+game) // want `A, .*#rooms`
	s.Join(s.ID(), "user:"+s.ID())                                   // want `A, .*#rooms` `ID returns a socketio.SocketID`
	s.Join()                                                         // want `A, .*#rooms`
	if s.Leave(game); s.Connected() {                                // want `A, .*#rooms`
		defer s.Leave(lobby) // want `A, .*#rooms`
	}
	go s.Join(game) // want `A, .*#rooms`
}

func identify(s, other socketio.Conn, names map[string]string) (string, error) { // want `#conn`
	if s.ID() == other.ID() || s.ID() == "none" { // want `#rooms` `#rooms` `#rooms`
		return "", fmt.Errorf("no name for %s", s.ID()) // want `#rooms`
	}
	id := s.ID()                                            // want `#rooms`
	return names[id] + string(other.ID()) + s.ID()[:4], nil // want `#rooms`
}

func selectRooms(nsp *socketio.ServerNamespace, s socketio.Conn, room string) { // want `#namespaces` `#conn`
	one := nsp.To(lobby, room)                // want `To takes values of type socketio.Room .A, .*#rooms`
	two := nsp.To(lobby).Except(s.ID(), room) // want `To takes` `Except takes`
	three := nsp.Except(s.ID())               // want `Except takes`
	fmt.Println(one, two, three, nsp.Name())
}
