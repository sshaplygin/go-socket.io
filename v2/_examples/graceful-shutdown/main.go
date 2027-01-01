// Command graceful-shutdown is the chat on net/http behind a load balancer: after SIGTERM it first
// reports that it is not ready, and goes on until the load balancer has noticed.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

func main() {
	addr := flag.String("addr", ":8000", "address of the server")
	delay := flag.Duration("delay", 3*time.Second, "time between the signal and the shutdown")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr, *delay); err != nil {
		panic(err)
	}
}

func run(ctx context.Context, addr string, delay time.Duration) error {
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
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
		if ctx.Err() != nil {
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
		}
	})

	// serving ends the delay after ctx. serve then sends what is queued for each client and waits for the
	// handlers and OnDisconnect, for at most 10 s. The clients connect again, to another instance.
	serving, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	defer context.AfterFunc(ctx, func() {
		slog.Info("graceful-shutdown: not ready", "delay", delay)
		time.AfterFunc(delay, stop)
	})()
	return serve(serving, srv, &http.Server{Addr: addr, Handler: mux, ReadTimeout: 30 * time.Second})
}
