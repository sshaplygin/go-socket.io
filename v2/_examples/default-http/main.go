// Command default-http is the chat on net/http.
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
	// Browsers can connect from pages of the same origin only; gin-cors shows how to allow others.
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		return err
	}
	if err := registerChat(ctx, srv); err != nil {
		return errors.Join(err, srv.Close())
	}

	mux := http.NewServeMux()
	mux.Handle("/socket.io/", srv)
	mux.Handle("/", http.FileServer(http.Dir("../asset")))
	return serve(ctx, srv, &http.Server{Addr: addr, Handler: mux, ReadTimeout: 30 * time.Second})
}
