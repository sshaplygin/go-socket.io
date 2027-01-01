// Command gin-cors is the chat on gin for a page of another origin.
package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

func main() {
	addr := flag.String("addr", ":8000", "address of the server")
	allowOrigin := flag.String("allow-origin", "http://localhost:3000", "origin allowed besides that of the server")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr, *allowOrigin); err != nil {
		panic(err)
	}
}

func run(ctx context.Context, addr, allowOrigin string) error {
	srv, router, err := newServer(ctx, allowOrigin)
	if err != nil {
		return err
	}
	return serve(ctx, srv, &http.Server{Addr: addr, Handler: router, ReadTimeout: 30 * time.Second})
}

// newServer leaves CORS to the transports: polling writes the CORS headers for the origins that
// CheckOrigin allows, and websocket refuses the others. A CORS middleware in front of the server has to
// keep the Origin header of the request and must not write these headers too.
func newServer(ctx context.Context, allowOrigin string) (*socketio.Server, http.Handler, error) {
	checkOrigin := func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" || origin == allowOrigin { // only a browser sends an origin
			return true
		}
		u, err := url.Parse(origin)
		return err == nil && strings.EqualFold(u.Host, r.Host)
	}
	srv, err := socketio.NewServer(socketio.Options{
		Engine: engineio.Options{Transports: []transport.Transport{
			&polling.Transport{CheckOrigin: checkOrigin},
			&websocket.Transport{CheckOrigin: checkOrigin},
		}},
	})
	if err != nil {
		return nil, nil, err
	}
	if err := registerChat(ctx, srv); err != nil {
		return nil, nil, errors.Join(err, srv.Close())
	}

	router := gin.New()
	router.GET("/socket.io/*any", gin.WrapH(srv))
	router.POST("/socket.io/*any", gin.WrapH(srv))
	router.OPTIONS("/socket.io/*any", gin.WrapH(srv)) // the preflight, which a client with extraHeaders needs
	router.StaticFS("/public", http.Dir("../asset"))
	return srv, router, nil
}
