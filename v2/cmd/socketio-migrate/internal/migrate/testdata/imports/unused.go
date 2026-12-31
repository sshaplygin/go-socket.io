package imports

import (
	"time" // want `nothing uses the import time any more`

	socketio "github.com/sshaplygin/go-socket.io" // want `the import path becomes`
	// The options of the engine.
	"github.com/sshaplygin/go-socket.io/engineio" // want `nothing uses the import github.com/sshaplygin/go-socket.io/engineio any more`
)

func quiet() (*socketio.Server, error) {
	server := socketio.NewServer( // want `#options`
		socketio.WithCloseTimeout(5*time.Second),             // want `WithCloseTimeout goes away: .*B, `
		socketio.WithEngineOptions(engineio.WithCORS(false)), // want `WithEngineOptions` `WithCORS goes away`
	)
	return server, nil
}
