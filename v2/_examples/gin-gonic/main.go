// Command gin-gonic is the chat on gin.
package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

func main() {
	addr := flag.String("addr", ":8000", "address of the server")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr); err != nil {
		panic(err)
	}
}

func run(ctx context.Context, addr string) error {
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		return err
	}
	if err := registerChat(ctx, srv); err != nil {
		return errors.Join(err, srv.Close())
	}

	router := gin.New()
	router.GET("/socket.io/*any", gin.WrapH(srv))
	router.POST("/socket.io/*any", gin.WrapH(srv))
	router.StaticFS("/public", http.Dir("../asset"))
	return serve(ctx, srv, &http.Server{Addr: addr, Handler: router, ReadTimeout: 30 * time.Second})
}
