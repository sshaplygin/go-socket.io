// Package admin connects a go-socket.io v2 server to the official Socket.IO Admin UI.
// docs/ADMIN_UI.md of the repository owns the contract: the events, the authentication, the
// limits and how the UI is connected.
//
// Instrument prepares the options of the server and Start creates the admin namespace:
//
//	authenticate, err := admin.BasicAuth("admin", bcryptHash)
//	// ...
//	opts, ui, err := admin.Instrument(socketio.Options{}, admin.Options{Authenticate: authenticate})
//	// ...
//	srv, err := socketio.NewServer(opts)
//	// ...
//	err = ui.Start(ctx, srv)
//
// The package is being added by the stages B3 to B5 of docs/ROADMAP.md. It authenticates admin
// clients and keeps their sessions. It sends no features, statistics, sockets or events yet and
// ignores commands, so the UI logs in and shows nothing.
package admin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// Admin is the instrumentation of one server. Instrument creates it. Its methods are safe for
// concurrent use.
type Admin struct {
	cfg  Options // with the defaults applied
	next socketio.AdapterFactory

	mu      sync.Mutex // no function of the server or of the application is called under it
	started bool
	closed  bool
	nsp     *socketio.Namespace // the admin namespace, from the start of its factory on
	// clients has the mark of each socket whose CONNECT passed the check and that has not
	// ended. leaving counts its entries.
	clients map[*socketio.Socket]*client
	leaving sync.WaitGroup

	release func() // the default server ID, once; does nothing for an explicit one
}

// client is an admin client that has passed the check.
type client struct {
	by      string // how it has logged in: the value of the record
	session string // the new session, "" for none
}

var (
	errInstrumented = errors.New("admin: the options are already instrumented")
	errBound        = errors.New("admin: the options of one Instrument belong to one server")
	errStarted      = errors.New("admin: already started")
	errClosed       = errors.New("admin: closed")
	errForeign      = errors.New("admin: the server was not built from the options that Instrument returned")
	errServerID     = errors.New("admin: ServerID is required: another instrumentation of this process uses the host name")
)

// Instrument returns a copy of opts for one call of NewServer, with the hooks of the module
// chained after its own and its adapter factory wrapped. It validates both arguments and
// starts nothing. Options that Instrument returned are not instrumented again: it returns an
// error for them.
//
// A factory of the application that wraps the returned one, or that the returned one wraps, has
// to pass on the context it received. Two instrumentations of one server are then found also
// when such a factory is between them: no namespace of the server can be created.
//
// The default ServerID is taken until Admin.Close.
func Instrument(opts socketio.Options, cfg Options) (socketio.Options, *Admin, error) {
	a := &Admin{next: opts.Adapter, clients: make(map[*socketio.Socket]*client), release: func() {}}
	if opts.Adapter != nil && codeOf(opts.Adapter) == codeOf(a.adapter) {
		return socketio.Options{}, nil, errInstrumented
	}
	if a.next == nil {
		a.next = socketio.MemoryAdapter
	}
	if _, err := opts.Normalize(); err != nil {
		return socketio.Options{}, nil, err
	}
	var err error
	if a.cfg, err = cfg.normalize(); err != nil {
		return socketio.Options{}, nil, err
	}
	if a.cfg.ServerID == "" { // last, because only Close gives it back
		if a.cfg.ServerID, a.release, err = takeHostname(); err != nil {
			return socketio.Options{}, nil, err
		}
	}
	opts.Adapter = a.adapter
	opts.Engine.Hooks = engineio.ChainHooks(opts.Engine.Hooks, &engineio.Hooks{SessionOpen: rememberSID})
	return opts, a, nil
}

// codeOf returns the code address of f, by which Instrument recognizes its own factory. That
// is the same for every method value of Admin.adapter; a closure would not do, because the
// compiler can copy its code to each place where the function that makes it is inlined.
func codeOf(f socketio.AdapterFactory) uintptr { return reflect.ValueOf(f).Pointer() }

// hostname is taken while an instrumentation of the process uses the default server ID.
var hostname struct {
	mu    sync.Mutex
	taken bool
}

func takeHostname() (name string, release func(), err error) {
	if name, err = os.Hostname(); err != nil {
		return "", nil, fmt.Errorf("admin: ServerID is required: %w", err)
	}
	hostname.mu.Lock()
	defer hostname.mu.Unlock()
	if hostname.taken {
		return "", nil, errServerID
	}
	hostname.taken = true
	return name, sync.OnceFunc(func() {
		hostname.mu.Lock()
		defer hostname.mu.Unlock()
		hostname.taken = false
	}), nil
}

// sidKey is the key of the Engine.IO session ID in the context of a session, and so in that of
// its sockets.
type sidKey struct{}

func rememberSID(ctx context.Context, s engineio.SessionInfo) context.Context {
	return context.WithValue(ctx, sidKey{}, s.SID)
}

// markKey is the key of the mark that adapter passes to the factory it calls.
type markKey struct{}

// adapter is the factory that Instrument returns. For the admin namespace it registers the
// functions of the module before it calls the factory of the application, so the namespace
// never exists without the check, whoever creates it.
func (a *Admin) adapter(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
	if ctx.Value(markKey{}) != nil {
		return nil, errInstrumented
	}
	ctx = context.WithValue(ctx, markKey{}, true)
	if nsp.Name() != a.cfg.Namespace {
		return a.next(ctx, nsp)
	}
	if err := a.bind(nsp); err != nil {
		return nil, err
	}
	built := false
	defer func() { // also when the factory of the application ends the goroutine
		if !built {
			a.unbind()
		}
	}()
	if err := errors.Join(nsp.Use(a.authenticate), nsp.OnConnect(a.connect), nsp.OnRaw(a.event)); err != nil {
		return nil, fmt.Errorf("admin: %w", err)
	}
	adapter, err := a.next(ctx, nsp)
	// Nothing here can fail from now on: nobody would close the adapter.
	built = err == nil && adapter != nil
	return adapter, err
}

// bind makes nsp the admin namespace, unless there is one.
func (a *Admin) bind(nsp *socketio.Namespace) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.nsp != nil {
		return errBound
	}
	a.nsp = nsp
	return nil
}

func (a *Admin) unbind() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.nsp = nil
}

// Start creates the admin namespace of srv and admits clients. It fails when NewServer did
// not build srv from the options that Instrument returned, or when an earlier call
// succeeded; after a failure it can be called again. ctx bounds the creation of the
// namespace.
//
// A server that was built from other options keeps a namespace of that name, without the
// functions of the module: the server is asked for the namespace to find that out.
func (a *Admin) Start(ctx context.Context, srv *socketio.Server) error {
	a.mu.Lock()
	err := a.startable()
	a.mu.Unlock()
	if err != nil {
		return err
	}
	nsp, err := srv.Namespace(ctx, a.cfg.Namespace)
	if err != nil {
		return fmt.Errorf("admin: %w", err)
	}
	if err := a.start(nsp); err != nil {
		return err
	}
	if a.cfg.DisableAuth {
		nsp.Logger().WarnContext(ctx, "admin: authentication disabled", "nsp", nsp.Name())
	}
	return nil
}

func (a *Admin) start(nsp *socketio.Namespace) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.startable(); err != nil {
		return err
	}
	if a.nsp != nsp {
		return errForeign
	}
	a.started = true
	return nil
}

// startable is called with mu held.
func (a *Admin) startable() error {
	switch {
	case a.closed:
		return errClosed
	case a.started:
		return errStarted
	}
	return nil
}

// Close ends the admin clients, rejects later ones and gives the default ServerID back. A
// client gets a DISCONNECT, after which the UI does not connect again. Close returns when these
// clients have ended, which for one whose CONNECT is not answered yet is at the latest after
// socketio.Options.ConnectTimeout. It is idempotent and can be called before Start and after
// the end of the server. An Admin that was closed does not start again.
//
// It does not wait for a running AuthFunc or SessionStore, whose client is rejected when it
// returns.
func (a *Admin) Close() error {
	a.mu.Lock()
	a.closed = true
	open := make([]*socketio.Socket, 0, len(a.clients))
	for s := range a.clients {
		open = append(open, s)
	}
	a.mu.Unlock()
	for _, s := range open {
		_ = s.Disconnect() // always nil
	}
	a.leaving.Wait()
	a.release()
	return nil
}

// admitting reports whether Start has succeeded and Close was not called.
func (a *Admin) admitting() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.started && !a.closed
}

// mark records that s has passed the check, until its context ends. It returns false when the
// module admits no client.
func (a *Admin) mark(s *socketio.Socket, c *client) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.started || a.closed {
		return false
	}
	a.clients[s] = c
	a.leaving.Add(1)
	context.AfterFunc(s.Context(), func() { // on a goroutine of its own
		defer a.leaving.Done()
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.clients, s)
	})
	return true
}

// marked returns the mark of s, or nil. Whatever sends to an admin client or acts for one asks
// it first.
func (a *Admin) marked(s *socketio.Socket) *client {
	if !s.Connected() { // the mark can be there for a moment longer
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.clients[s]
}

var sessionEvent = socketio.NewEvent[string]("session")

// connect is the OnConnect of the admin namespace. What it sends follows the CONNECT ack.
func (a *Admin) connect(ctx context.Context, s *socketio.Socket) error {
	c := a.marked(s)
	if c == nil {
		return errInvalidCredentials
	}
	if c.session == "" {
		return nil
	}
	return sessionEvent.Emit(ctx, s, c.session)
}

// event is the OnRaw of the admin namespace. It ignores every event, the commands included.
func (a *Admin) event(context.Context, *socketio.Socket, socketio.RawEvent) error { return nil }
