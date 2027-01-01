// Command gf is the chat on GoFrame.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/net/ghttp"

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

	s := g.Server()
	s.SetDumpRouterMap(false)
	s.BindHandler("/socket.io/*any", ghttp.WrapH(srv))
	s.AddStaticPath("/public", "../asset")

	// GoFrame serves with an http.Server of its own, so this example has no lifecycle.go. s.Start ends the
	// process when it cannot open the address, so it gets an open listener; unlike s.Run it leaves the
	// signals to main.
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return errors.Join(err, srv.Close())
	}
	if err := errors.Join(s.SetListener(l), s.Start()); err != nil {
		return errors.Join(err, l.Close(), srv.Close())
	}
	fmt.Printf("Listening on http://%s\n", l.Addr())
	<-ctx.Done()

	// Socket.IO first: http.Server neither closes websocket connections nor ends a long poll.
	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = srv.Shutdown(drain)
	if errors.Is(err, context.DeadlineExceeded) {
		// The usual cause is a client over polling that is gone and fetches no message any more. The
		// server is closed all the same.
		slog.Warn("shutdown: messages were discarded", "err", err)
		err = nil
	}
	return errors.Join(err, s.Shutdown())
}
