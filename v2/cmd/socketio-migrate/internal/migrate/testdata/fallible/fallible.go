// Package fallible has the statements around a call that returns an error in v2.
package fallible

import (
	"errors"
	"net/http"
	"os"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio" // want `#imports`
)

type app struct {
	name   string
	server *socketio.Server
}

type limits struct{ connections int }

var packageServer = newQuietServer()

var direct = socketio.NewServer(quiet()) // want `NewServer takes .*; v1 could not fail here: return the error instead of the panic .B, .*#options` `C, .*#options` `#cors`

func quiet() socketio.Option { return nil } // want `C, .*#mapping`

func newQuietServer() *socketio.Server {
	return socketio.NewServer(socketio.WithEngineOptions(engineio.WithCORS(false))) // want `return the error instead of the panic .B, ` `#options` `#options`
}

func define() {
	server := socketio.NewServer() // want `return the error instead of the panic .B, ` `#cors`
	http.Handle("/socket.io/", server)
}

func results(name string) (*app, limits, int, string, func(), error) {
	server := socketio.NewServer() // want `returns an error .A, ` `#cors`
	return &app{name, server}, limits{}, 0, "", nil, nil
}

func literal(name string) (*app, error) {
	return &app{
		name:   name,
		server: socketio.NewServer(), // want `returns an error .A, ` `#cors`
	}, nil
}

func variable() error {
	var server = socketio.NewServer()                 // want `returns an error .A, ` `#cors`
	var typed *socketio.Server = socketio.NewServer() // want `B, .*#options` `#cors`
	http.Handle("/a/", server)
	http.Handle("/b/", typed)
	return nil
}

func assign(a *app) error {
	a.server = socketio.NewServer() // want `returns an error .A, ` `#cors`
	_ = socketio.NewServer()        // want `returns an error .A, ` `#cors`
	socketio.NewServer()            // want `returns an error .A, ` `#cors`
	return nil
}

func condition(on bool) error {
	if server := socketio.NewServer(); on { // want `B, .*#options` `#cors`
		http.Handle("/a/", server)
	}
	return nil
}

// names has variables with the name err.
func names() (err error) {
	defer func() { err = errors.Join(err, os.Remove("lock")) }()
	server := socketio.NewServer() // want `#options` `#cors`
	http.Handle("/a/", server)
	return err
}

func reuse() error {
	file, err := os.Open("a")
	if err != nil {
		return err
	}
	server := socketio.NewServer() // want `#options` `#cors`
	http.Handle("/a/", server)
	_, err = file.Stat()
	return err
}

func read() error {
	_, err := os.Open("a")
	server := socketio.NewServer() // want `#options` `#cors`
	http.Handle("/a/", server)
	return err
}

func later() error {
	server := socketio.NewServer() // want `#options` `#cors`
	http.Handle("/a/", server)
	file, err := os.Open("a")
	if err != nil {
		return err
	}
	return file.Close()
}

func single() error {
	server := socketio.NewServer() // want `#options` `#cors`
	http.Handle("/a/", server)
	err := os.Remove("a")
	return err
}

func function() error {
	start := func() {
		server := socketio.NewServer() // want `B, .*#options` `#cors`
		http.Handle("/a/", server)
	}
	start()
	return nil
}

func zero[T any]() (value T, list [2]int, ok bool, err error) {
	server := socketio.NewServer() // want `returns an error .A, ` `#cors`
	http.Handle("/a/", server)
	return value, list, true, nil
}
