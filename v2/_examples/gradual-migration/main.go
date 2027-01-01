// Command gradual-migration serves the clients of go-socket.io v1 and v2 on one URL, for an application
// that cannot update all its clients at once.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/_examples/gradual-migration/chat"
	"github.com/sshaplygin/go-socket.io/v2/_examples/gradual-migration/current"
	"github.com/sshaplygin/go-socket.io/v2/_examples/gradual-migration/legacy"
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
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	fmt.Printf("Listening on http://%s\n", l.Addr())
	return serve(ctx, l)
}

// serve runs both servers on l until ctx is done.
func serve(ctx context.Context, l net.Listener) error {
	c := &chat.Chat{}
	v2, err := current.New(ctx, c)
	if err != nil {
		return errors.Join(err, l.Close())
	}
	v1 := legacy.New(c)
	c.Add(v1)
	c.Add(v2)

	mux := http.NewServeMux()
	mux.Handle("/socket.io/", byProtocol(v1, v2))
	// v1 shows how many old clients are connected. When none comes back, legacy and byProtocol can go.
	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int{"v1": v1.Count(), "v2": v2.Count(), "online": c.Online()})
	})
	h := &http.Server{Handler: mux, ReadTimeout: 30 * time.Second}
	failed := make(chan error, 1)
	go func() { failed <- h.Serve(l) }()
	select {
	case <-ctx.Done():
	case err = <-failed:
	}

	// The end of both servers, and only then that of HTTP, which waits for the long polls.
	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	drainErr := v2.Shutdown(drain)
	if errors.Is(drainErr, context.DeadlineExceeded) {
		// The usual cause is a client over polling that is gone and fetches no message any more.
		slog.Warn("shutdown: messages were discarded", "err", drainErr)
		drainErr = nil
	}
	err = errors.Join(err, drainErr, v1.Close())
	// http.Server waits 5 s for a connection that has sent no request yet.
	end, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(err, h.Shutdown(end))
}

// byProtocol sends each request to the server of its client. socket.io-client 3.x and 4.x have EIO=4 in the
// query of every request, also in those of an open session, and socket.io-client 1.x and 2.x have EIO=3.
// Go-socket.io v1 does not check EIO, so it gets everything else.
func byProtocol(legacy, current http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("EIO") == "4" {
			current.ServeHTTP(w, r)
		} else {
			legacy.ServeHTTP(w, r)
		}
	})
}
