// Command pprof is the chat on net/http, with the profiles of the process on an address of their own.
package main

import (
	"context"
	"errors"
	"flag"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

func main() {
	addr := flag.String("addr", ":8000", "address of the server")
	debugAddr := flag.String("debug-addr", "127.0.0.1:8001", "address of the profiles")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr, *debugAddr); err != nil {
		panic(err)
	}
}

func run(ctx context.Context, addr, debugAddr string) error {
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

	// The profiles show the inside of the process, so they are not on the public address.
	debug := http.NewServeMux()
	debug.HandleFunc("/debug/pprof/", pprof.Index)
	debug.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	debug.HandleFunc("/debug/pprof/profile", pprof.Profile)
	debug.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	debug.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return serve(ctx, srv,
		&http.Server{Addr: addr, Handler: mux, ReadTimeout: 30 * time.Second},
		&http.Server{Addr: debugAddr, Handler: debug, ReadTimeout: 30 * time.Second},
	)
}
