// Package cors has the cases of the CORS default of v1.
package cors

import (
	"net/http"

	socketio "github.com/sshaplygin/go-socket.io"                     // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio"                     // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport"           // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport/polling"   // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport/websocket" // want `#imports`
)

func sameOrigin(r *http.Request) bool { return r.Header.Get("Origin") == "https://example.com" }

func byDefault() (*socketio.Server, error) {
	server := socketio.NewServer() // want `NewServer takes` `a browser of another origin loses access.*B, .*#cors`
	return server, nil
}

func checked() (*socketio.Server, error) {
	server := socketio.NewServer(socketio.WithEngineOptions(engineio.WithTransports( // want `#options` `#options` `#options`
		&polling.Transport{CheckOrigin: sameOrigin},
		&websocket.Transport{CheckOrigin: sameOrigin},
	)))
	return server, nil
}

func off() (*socketio.Server, error) {
	server := socketio.NewServer( // want `#options`
		socketio.WithEngineOptions( // want `#options`
			engineio.WithCORS(false),           // want `WithCORS goes away: .*A, `
			engineio.WithPingInterval(maximum), // want `#options`
		),
	)
	return server, nil
}

func offAndChecked() (*socketio.Server, error) {
	ws := &websocket.Transport{CheckOrigin: sameOrigin}
	server := socketio.NewServer(socketio.WithEngineOptions( // want `#options` `#options`
		engineio.WithTransports(polling.Default, ws), // want `#options`
		engineio.WithCORS(false),                     // want `WithCORS goes away`
	))
	return server, nil
}

func on() (*socketio.Server, error) {
	server := socketio.NewServer(socketio.WithEngineOptions(engineio.WithCORS(true))) // want `#options` `#options` `WithCORS goes away` `#cors`
	return server, nil
}

func halfChecked() (*socketio.Server, error) {
	list := []transport.Transport{&polling.Transport{CheckOrigin: sameOrigin}, websocket.Default}
	server := socketio.NewServer(socketio.WithEngineOptions(engineio.WithTransports(list...))) // want `#options` `#options` `#options` `#cors`
	return server, nil
}
