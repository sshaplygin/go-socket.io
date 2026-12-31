package options

import (
	"net/http"
	"time"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio" // want `#imports`
)

func unsupported(drain time.Duration) (*socketio.Server, error) {
	timeout := drain * 2
	server := socketio.NewServer( // want `#options` `#cors`
		socketio.WithAdapter(nil),          // want `does not rewrite this use of socketio.WithAdapter: set Adapter of .*C, .*#options`
		socketio.WithCloseTimeout(timeout), // want `C, .*#options`
		socketio.WithEngineOptions( // want `#options`
			engineio.WithCookie(&http.Cookie{Name: "io"}), // want `C, `
			engineio.WithCookieEnabled(true),              // want `C, `
			engineio.WithUpgrades(false),                  // want `C, `
			engineio.WithPingInterval(time.Second),        // want `A, `
		),
	)
	return server, nil
}

func built(opts ...socketio.Option) (*socketio.Server, error) { // want `the tool does not rewrite socketio.Option: build a socketio.Options .C, .*#options`
	opts = append(opts, socketio.WithCloseTimeout(time.Second)) // want `C, .*#options`
	server := socketio.NewServer(opts...)                       // want `built at run time.*C, .*#options`
	return server, nil
}

func mixed(extra socketio.Option) (*socketio.Server, error) { // want `C, .*#options`
	server := socketio.NewServer(socketio.WithWriteBufferSize(8), extra) // want `#options` `#options` `built at run time` `#cors`
	return server, nil
}
