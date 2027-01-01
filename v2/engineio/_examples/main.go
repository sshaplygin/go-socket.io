// Command _examples is an Engine.IO server that sends each message back to its client. Run it from
// the v2 directory:
//
//	go run ./engineio/_examples -addr 127.0.0.1:8080
//
// go build needs -o there, because the default name of the output is that of the directory v2/_examples.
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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop) // from then on a second signal ends the process at once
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
// websocket transport closes the sockets in the background, which can take longer.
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
			connections.Go(func() { handle(ctx, log, conn.(session)) })
		}
	})

	mux := http.NewServeMux()
	mux.Handle("/engine.io/", eio)
	h := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn)}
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
	if cut := h.Shutdown(end); cut != nil { // such as a POST whose body does not end
		log.Warn("requests cut", "err", cut)
		err = errors.Join(err, h.Close())
	}
	if serveErr := <-served; !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(fmt.Errorf("serve: %w", serveErr), err)
	}
	return err
}

// session is what Accept returns: the connections of a Server implement both.
type session interface {
	engineio.Conn
	engineio.Lifecycle
}

// handle serves conn until the client leaves, the connection fails or ctx is done. Whatever happens
// to it stays in the log: the other connections go on.
func handle(ctx context.Context, log *slog.Logger, conn session) {
	log = log.With("sid", conn.ID())
	log.Info("connected", "remote_addr", conn.RemoteAddr())

	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { // makes echo return
		defer close(closed)
		if err := conn.CloseWithReason(string(engineio.CloseServerShuttingDown)); err != nil {
			log.Warn("close failed", "err", err)
		}
	})
	err := echo(conn)
	if !stop() {
		<-closed
	}

	switch reason := conn.CloseReason(); engineio.CloseReason(reason) {
	case engineio.CloseTransportClose, engineio.ClosePingTimeout, engineio.CloseServerShuttingDown:
		log.Info("disconnected", "reason", reason)
	default:
		log.Warn("connection failed", "reason", reason, "err", err)
	}
}

// The bounds of what one connection has read and not yet sent back.
const (
	maxQueued      = 1024    // messages in the queue; one more is being written
	maxQueuedBytes = 8 << 20 // of all of them
)

var errQueueFull = errors.New("more echoes wait than the queue holds")

type message struct {
	typ  frame.Type // text or binary
	data []byte
}

// echo sends the messages of conn back until a read or a write fails, and closes conn. The echoes that
// wait then are dropped.
//
// It has two goroutines, because a write can wait for the client while the client waits for a read: over
// polling a writer waits for the next poll, and the POST of the client for the reader of its last message.
// A client that is upgrading to websocket does not poll until its POST has ended. The heartbeat too needs a
// NextReader call that is always running. So the reader never waits for the writer: when the queue between
// them is full, it ends the connection.
func echo(conn session) error {
	queue := make(chan message, maxQueued)
	var queuedBytes atomic.Int64
	written := make(chan error, 1)
	go func() {
		err := write(conn, queue, &queuedBytes)
		if err != nil {
			err = errors.Join(err, conn.Close()) // makes read return
		}
		written <- err
	}()

	err := read(conn, queue, &queuedBytes)
	if errors.Is(err, errQueueFull) {
		conn.SetCloseReason("echo queue full")
	}
	close(queue)
	return errors.Join(err, conn.Close(), <-written) // Close makes write return
}

func read(conn session, queue chan<- message, queuedBytes *atomic.Int64) error {
	for {
		typ, r, err := conn.NextReader()
		if err != nil {
			return fmt.Errorf("next reader: %w", err)
		}
		data, err := io.ReadAll(r) // Options.MaxPayload bounds it
		if err = errors.Join(err, r.Close()); err != nil {
			return fmt.Errorf("read: %w", err)
		}
		if queuedBytes.Add(int64(len(data))) > maxQueuedBytes {
			return errQueueFull
		}
		select {
		case queue <- message{typ, data}:
		default:
			return errQueueFull
		}
	}
}

func write(conn session, queue <-chan message, queuedBytes *atomic.Int64) error {
	for m := range queue {
		w, err := conn.NextWriter(m.typ)
		if err != nil {
			return fmt.Errorf("next writer: %w", err)
		}
		_, err = w.Write(m.data)
		if err = errors.Join(err, w.Close()); err != nil { // Close sends the message
			return fmt.Errorf("write: %w", err)
		}
		queuedBytes.Add(-int64(len(m.data)))
	}
	return nil
}
