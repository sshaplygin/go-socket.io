// Command chat is a chat on go-socket.io v2: the namespace /chat with rooms, history, presence, direct
// messages and images, and beside it the default namespace with the chat of the Socket.IO repository.
package main

import (
	"context"
	"embed"
	"errors"
	"flag"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/server"
)

// pages has the page of /chat, index.html, and that of the default namespace, upstream/index.html.
//
//go:embed index.html upstream
var pages embed.FS

func main() {
	addr := flag.String("addr", "127.0.0.1:8090", "address of the server")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *addr); err != nil {
		panic(err)
	}
}

func run(ctx context.Context, addr string) error {
	log := server.NewLogger(os.Stderr)
	slog.SetDefault(log) // of chat.go and lifecycle.go
	telemetry, err := server.NewTelemetry(ctx)
	if err != nil {
		return err
	}
	srv, handler, err := newServer(ctx, log, telemetry)
	if err == nil {
		err = serve(ctx, srv, &http.Server{Addr: addr, Handler: handler, ReadTimeout: 30 * time.Second})
	}
	// Last, so that it gets the spans of the end of the sessions.
	end, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := telemetry.Shutdown(end); err != nil {
		log.Warn("shutdown: spans were discarded", "err", err) // the collector is gone, or there was none
	}
	return err
}

// newServer returns the Socket.IO server and the handler of all paths.
func newServer(ctx context.Context, log *slog.Logger, telemetry *server.Telemetry) (*socketio.Server, http.Handler, error) {
	srv, err := socketio.NewServer(server.Options(log, telemetry))
	if err != nil {
		return nil, nil, err
	}
	// The two namespaces share the server and nothing else.
	if err := errors.Join(registerChat(ctx, srv), server.Register(ctx, srv)); err != nil {
		return nil, nil, errors.Join(err, srv.Close())
	}
	upstream, err := fs.Sub(pages, "upstream")
	if err != nil {
		return nil, nil, errors.Join(err, srv.Close())
	}
	mux := http.NewServeMux()
	mux.Handle("/socket.io/", srv)
	mux.Handle("/metrics", telemetry.Metrics)
	mux.HandleFunc("/{$}", func(w http.ResponseWriter, r *http.Request) { http.ServeFileFS(w, r, pages, "index.html") })
	mux.Handle("/upstream/", http.StripPrefix("/upstream", http.FileServerFS(upstream)))
	mux.Handle("/main.js", http.FileServerFS(upstream)) // where the page of upstream looks for it
	return srv, mux, nil
}
