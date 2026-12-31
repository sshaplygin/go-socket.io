// Package users returns values of a v1 type.
package users

import socketio "github.com/sshaplygin/go-socket.io" // want `the import path becomes`

var byName map[string]socketio.Conn // want `Conn becomes`

// Find returns the socket of a user.
func Find(name string) socketio.Conn { return byName[name] } // want `Conn becomes`
