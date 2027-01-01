// Command iris is the chat on iris.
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

	"github.com/kataras/iris/v12"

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

	app := iris.New()
	app.HandleMany("GET POST", "/socket.io/{any:path}", iris.FromStd(srv))
	app.HandleDir("/", "../asset")
	// Without this option iris redirects /socket.io/ to /socket.io.
	app.Configure(iris.WithoutPathCorrection)
	// The application is an http.Handler, which app.Build completes.
	if err := app.Build(); err != nil {
		return errors.Join(err, srv.Close())
	}
	return serve(ctx, srv, &http.Server{Addr: addr, Handler: app, ReadTimeout: 30 * time.Second})
}
