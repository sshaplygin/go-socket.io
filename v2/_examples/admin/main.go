// Command admin is a server on go-socket.io v2 with a page that sends events and moves between rooms,
// and with the instrumentation for the official Socket.IO Admin UI.
package main

import (
	"cmp"
	"context"
	_ "embed"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"golang.org/x/crypto/bcrypt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	admin "github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

//go:embed index.html
var page []byte

type message struct {
	From string        `json:"from,omitempty"` // the server sets it
	Room socketio.Room `json:"room"`           // "" is every client
	Text string        `json:"text"`
}

type credentials struct {
	Name string `json:"name"`
}

var (
	chat   = socketio.NewEvent[message]("message") // from a client, and to the others
	join   = socketio.NewEvent[string]("join")
	leave  = socketio.NewEvent[string]("leave")
	upload = socketio.NewEvent[socketio.Binary]("upload")
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Stderr, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		panic(err)
	}
}

type config struct {
	origins  []string // of the UI
	commands bool
	password string
}

func run(ctx context.Context, logs io.Writer, args []string) error {
	flags := flag.NewFlagSet("admin", flag.ContinueOnError)
	flags.SetOutput(logs)
	address := flags.String("addr", "127.0.0.1:8080", "address of the server")
	origins := flags.String("ui-origins", "http://localhost:8081,http://127.0.0.1:8081,https://admin.socket.io",
		"origins of the Admin UI, separated by commas")
	commands := flags.Bool("commands", false, "accept the commands of the Admin UI")
	if err := flags.Parse(args); err != nil {
		return err
	}
	l, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	return serve(ctx, logs, l, config{
		origins: strings.Split(*origins, ","), commands: *commands, password: cmp.Or(os.Getenv("ADMIN_PASSWORD"), "changeit"),
	})
}

// serve runs the server on l until ctx is done.
func serve(ctx context.Context, logs io.Writer, l net.Listener, c config) error {
	log := slog.New(slog.NewTextHandler(logs, nil))
	srv, instrumentation, err := newServer(ctx, log, c)
	if err != nil {
		return errors.Join(err, l.Close())
	}
	mux := http.NewServeMux()
	mux.Handle("/socket.io/", srv)
	mux.HandleFunc("/{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(page)
	})
	h := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn)}
	failed := make(chan error, 1)
	go func() { failed <- h.Serve(l) }()
	log.Info("listening", "url", "http://"+l.Addr().String())
	select {
	case <-ctx.Done():
	case err = <-failed:
	}
	// Socket.IO first: http.Server does not close its websocket connections.
	drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	drainErr := srv.Shutdown(drain)
	if errors.Is(drainErr, context.DeadlineExceeded) {
		// The usual cause is a client over polling that is gone and fetches no message any more. The
		// server is closed all the same.
		log.Warn("shutdown: messages were discarded", "err", drainErr)
		drainErr = nil
	}
	// http.Server waits 5 s for a connection that has sent no request yet.
	end, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(err, drainErr, instrumentation.Close(), h.Shutdown(end))
}

func newServer(ctx context.Context, log *slog.Logger, c config) (*socketio.Server, *admin.Admin, error) {
	// An application gets the hash from its configuration, not the password.
	hash, err := bcrypt.GenerateFromPassword([]byte(c.password), bcrypt.DefaultCost)
	if err != nil {
		return nil, nil, err
	}
	login, err := admin.BasicAuth("admin", hash)
	if err != nil {
		return nil, nil, err
	}
	// The origins of the UI, and that of the page, which is the same as the server's. They apply to
	// every namespace.
	origin := func(r *http.Request) bool {
		o := r.Header.Get("Origin")
		return o == "" || o == "http://"+r.Host || slices.Contains(c.origins, o)
	}
	opts, instrumentation, err := admin.Instrument(socketio.Options{
		Logger: log,
		Engine: engineio.Options{Transports: []transport.Transport{
			&polling.Transport{CheckOrigin: origin},
			&websocket.Transport{CheckOrigin: origin},
		}},
	}, admin.Options{
		Authenticate:  login,
		Mode:          admin.ModeDevelopment, // shows every client; the default sends only statistics
		AllowCommands: c.commands,
	})
	if err != nil {
		return nil, nil, err
	}
	srv, err := socketio.NewServer(opts)
	if err != nil {
		return nil, nil, errors.Join(err, instrumentation.Close())
	}
	if err = handle(ctx, srv); err == nil {
		err = instrumentation.Start(ctx, srv)
	}
	if err != nil {
		return nil, nil, errors.Join(err, srv.Close(), instrumentation.Close())
	}
	return srv, instrumentation, nil
}

// handle registers the functions for the page.
func handle(ctx context.Context, srv *socketio.Server) error {
	n, err := srv.Namespace(ctx, "/")
	if err != nil {
		return err
	}
	return errors.Join(
		n.Use(socketio.Auth(func(_ context.Context, s *socketio.Socket, c credentials) error {
			if c.Name == "" {
				return errors.New("a name is required")
			}
			socketio.SetData(s, c) // the UI shows it
			return nil
		})),
		chat.Handle(n, func(ctx context.Context, s *socketio.Socket, m message) error {
			c, _ := socketio.Data[credentials](s)
			m.From = c.Name
			to := n.To()
			if m.Room != "" {
				to = n.To(m.Room)
			}
			// ctx ends when s leaves, and the others get the message all the same.
			_, err := chat.EmitTo(context.WithoutCancel(ctx), to, m)
			return err
		}),
		join.Handle(n, func(_ context.Context, s *socketio.Socket, room string) error { return s.Join(socketio.Room(room)) }),
		leave.Handle(n, func(_ context.Context, s *socketio.Socket, room string) error { return s.Leave(socketio.Room(room)) }),
		upload.Handle(n, func(context.Context, *socketio.Socket, socketio.Binary) error { return nil }),
	)
}
