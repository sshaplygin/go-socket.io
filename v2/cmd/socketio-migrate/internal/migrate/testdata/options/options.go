// Package options has the forms of an option list.
package options

import (
	"log/slog"
	"net/http"
	"time"

	socketio "github.com/sshaplygin/go-socket.io"                     // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio"                     // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport"           // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport/polling"   // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport/websocket" // want `#imports`
)

type config struct {
	logger  *slog.Logger
	queue   int
	origins func(*http.Request) bool
	body    int64
	drain   time.Duration
}

const (
	typedBody int64 = 512 << 10
	body            = 512 << 10
)

func lab(cfg config) (*socketio.Server, error) {
	return socketio.NewServer( // want `NewServer takes a socketio.Options and returns an error`
		socketio.WithLogger(cfg.logger), // want `#options`
		// Slow clients must not hold a packet for each of their events.
		socketio.WithWriteBufferSize(cfg.queue), // want `WithWriteBufferSize becomes the field OutboundQueueGroups`
		socketio.WithCloseTimeout(cfg.drain),    // want `WithCloseTimeout goes away`
		socketio.WithEngineOptions( // want `#options`
			engineio.WithPingInterval(10*time.Second), // want `#options`
			engineio.WithPingTimeout(5*time.Second),   // want `#options`
			engineio.WithCookieEnabled(false),         // want `WithCookieEnabled goes away: v2 sets no cookie`
			engineio.WithMaxHTTPBufferSize(cfg.body),  // want `WithMaxHTTPBufferSize becomes the field MaxPayload; for events above 1 MiB raise .*B, `
			engineio.WithTransports( // want `#options`
				&polling.Transport{CheckOrigin: cfg.origins},
				&websocket.Transport{CheckOrigin: cfg.origins, WriteBufferSize: 4096}, // The upgrade.
			),
		),
	), nil
}

func values(list []transport.Transport) error {
	first := socketio.NewServer(socketio.WithWriteBufferSize(-1), socketio.WithEngineOptions(engineio.WithPingTimeout(0)))                                       // want `#options` `the value selects the default` `#options` `the value selects the default` `#cors`
	second := socketio.NewServer(socketio.WithEngineOptions(engineio.WithMaxHTTPBufferSize(typedBody), engineio.WithTransports(list...)))                        // want `#options` `#options` `#options` `#options` `#cors`
	third := socketio.NewServer(socketio.WithEngineOptions(engineio.WithMaxHTTPBufferSize(body)), socketio.WithLogger(nil), socketio.WithLogger(slog.Default())) // want `NewServer takes` `WithEngineOptions becomes` `field MaxPayload \[A, ` `a later option replaces this one` `WithLogger becomes` `#cors`
	fourth := socketio.NewServer(socketio.WithEngineOptions(engineio.WithMaxHTTPBufferSize(8 << 20)))                                                            // want `#options` `#options` `raise MaxEventBytes.*B, ` `#cors`
	http.Handle("/first/", first)
	http.Handle("/second/", second)
	http.Handle("/third/", third)
	http.Handle("/fourth/", fourth)
	return nil
}
