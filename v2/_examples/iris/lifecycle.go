package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// serve runs the endpoints until ctx is done or one of them fails, and then shuts everything down.
//
// This file is byte-identical in every example that has it and builds; "make examples" fails when a
// copy differs.
func serve(ctx context.Context, srv *socketio.Server, endpoints ...*http.Server) (err error) {
	defer func() {
		// Socket.IO first: http.Server neither closes websocket connections nor ends a long poll.
		drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if drainErr := srv.Shutdown(drain); errors.Is(drainErr, context.DeadlineExceeded) {
			// The usual cause is a client over polling that is gone and fetches no message any more. The
			// server is closed all the same.
			slog.Warn("shutdown: messages were discarded", "err", drainErr)
		} else {
			err = errors.Join(err, drainErr)
		}
		// http.Server waits 5 s for a connection that has sent no request yet.
		end, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, endpoint := range endpoints {
			err = errors.Join(err, endpoint.Shutdown(end))
		}
	}()

	failed := make(chan error, len(endpoints))
	for _, endpoint := range endpoints {
		l, err := net.Listen("tcp", endpoint.Addr)
		if err != nil {
			return err
		}
		fmt.Printf("Listening on http://%s\n", l.Addr())
		go func() { failed <- endpoint.Serve(l) }()
	}

	select {
	case <-ctx.Done():
		return nil
	case err := <-failed:
		return err
	}
}
