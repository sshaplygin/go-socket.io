// Command _examples is an Engine.IO server that sends each message back to its client. Run it from
// the v2 directory:
//
//	go run ./engineio/_examples -addr 127.0.0.1:8080
//
// A client of Engine.IO protocol 4 connects to http://127.0.0.1:8080/engine.io/, the default path of
// engine.io-client.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Stderr, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		panic(err)
	}
}

func run(ctx context.Context, logs io.Writer, args []string) error {
	flags := flag.NewFlagSet("engineio-echo", flag.ContinueOnError)
	flags.SetOutput(logs)
	address := flags.String("addr", "127.0.0.1:8080", "address of the server")
	if err := flags.Parse(args); err != nil {
		return err
	}
	l, err := net.Listen("tcp", *address)
	if err != nil {
		return err // names the operation and the address
	}
	return serve(ctx, logs, l)
}

// serve runs the server on l until ctx is done or l fails. Every session has ended when it returns. The
// socket of a websocket session can stay open for about a second more, for the close frame and to
// discard what the client still sends.
func serve(ctx context.Context, logs io.Writer, l net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	log := slog.New(slog.NewTextHandler(logs, nil))
	eio := engineio.NewServer(&engineio.Options{Logger: log})

	var connections sync.WaitGroup
	connections.Go(func() {
		for {
			conn, err := eio.Accept()
			if err != nil {
				return // io.EOF, after Close of the server
			}
			connections.Go(func() { handle(ctx, log, conn) })
		}
	})

	mux := http.NewServeMux()
	mux.Handle("/engine.io/", eio)
	h := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn)}
	served := make(chan error, 1)
	go func() {
		served <- h.Serve(l)
		cancel()
	}()
	log.Info("listening", "url", "http://"+l.Addr().String()+"/engine.io/")
	<-ctx.Done()

	// Engine.IO first: http.Server waits for the polls of open connections, and does not close
	// websocket connections. Close of the Engine.IO server refuses new connections; those that
	// Accept has returned belong to the application, and handle closes them.
	err := eio.Close()
	connections.Wait()
	end, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if h.Shutdown(end) != nil {
		err = errors.Join(err, h.Close()) // cuts the requests that have not ended in time
	}
	if serveErr := <-served; !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(fmt.Errorf("serve: %w", serveErr), err)
	}
	return err
}

// handle serves conn until the client leaves, the connection fails or ctx is done. Whatever happens
// to it stays in the log: the other connections go on.
func handle(ctx context.Context, log *slog.Logger, conn engineio.Conn) {
	log = log.With("sid", conn.ID())
	log.Info("connected", "remote_addr", conn.RemoteAddr())
	session := conn.(engineio.Lifecycle) // the connections of a Server implement it

	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { // makes echo return
		defer close(closed)
		if err := session.CloseWithReason(string(engineio.CloseServerShuttingDown)); err != nil {
			log.Warn("close failed", "err", err)
		}
	})
	err := echo(conn)
	if !stop() {
		<-closed
	}

	// The reason is empty when the connection is still open, after a message that cannot be sent.
	reason := session.CloseReason()
	if err := conn.Close(); err != nil {
		log.Warn("close failed", "err", err)
	}
	switch engineio.CloseReason(reason) {
	case engineio.CloseTransportClose, engineio.ClosePingTimeout, engineio.CloseServerShuttingDown:
		log.Info("disconnected", "reason", reason)
	default:
		log.Warn("connection failed", "reason", reason, "err", err)
	}
}

// echo sends the messages of conn back until a read or a write fails. It writes on the goroutine that
// reads, which is enough for an echo. An application that does more with a message hands it to another
// goroutine: the heartbeat of the connection needs a NextReader call that is always running.
func echo(conn engineio.Conn) error {
	for {
		typ, r, err := conn.NextReader()
		if err != nil {
			return fmt.Errorf("next reader: %w", err)
		}
		// The whole message, which Options.MaxPayload bounds: over polling the request of the client
		// waits for Close of the reader, and a writer for the next poll.
		message, err := io.ReadAll(r)
		if err = errors.Join(err, r.Close()); err != nil {
			return fmt.Errorf("read: %w", err)
		}
		w, err := conn.NextWriter(typ) // text or binary, as the message
		if err != nil {
			return fmt.Errorf("next writer: %w", err)
		}
		_, err = w.Write(message)
		if err = errors.Join(err, w.Close()); err != nil { // Close sends the message
			return fmt.Errorf("write: %w", err)
		}
	}
}
