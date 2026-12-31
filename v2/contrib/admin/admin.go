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
// The production mode of the UI has the statistics of the server, and development mode also its
// sockets, rooms and events. With Options.AllowCommands the UI can join, leave and disconnect
// sockets and send events to them.
package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// Admin is the instrumentation of one server. Instrument creates it. Its methods are safe for
// concurrent use.
type Admin struct {
	cfg  Options // with the defaults applied
	next socketio.AdapterFactory

	limits     socketio.Options // of the server, with the defaults applied
	redact     redactor
	maxMessage int // the bytes that the arguments of an admin event can have with its name
	maxRecord  int // the bytes of the record of a socket

	hostname string // "" when the system does not tell it
	counts   counters

	// observing serializes attach and detach. No function that observe calls takes it, and it is
	// taken without mu held.
	observing sync.Mutex
	views     atomic.Pointer[[]*view] // replaced as a whole; nil without a development client
	unobserve func()                  // ends the observer of the server

	mu     sync.Mutex       // no function of the server or of the application is called under it
	srv    *socketio.Server // from Start on
	closed bool
	nsp    *socketio.Namespace // the admin namespace, from Start on
	// bound has, until Start, the namespaces that have the functions of the module and whose call of
	// the factory has not failed. They are of one server.
	bound map[*socketio.Namespace]struct{}
	// clients has the mark of each socket whose CONNECT passed the check and that has not
	// ended. leaving counts its entries, the goroutine of sendStats, the workers and the running
	// commands.
	clients   map[*socketio.Socket]*client
	leaving   sync.WaitGroup
	receivers int           // the clients that get server_stats
	stop      chan struct{} // ends sendStats; nil without a receiver

	closing context.Context // ends with Close
	end     context.CancelFunc

	release func() // the default server ID, once; does nothing for an explicit one
}

// client is an admin client that has passed the check.
type client struct {
	by      string // how it has logged in: the value of the record
	session string // the new session, "" for none

	receives bool  // server_stats; Admin.mu guards it
	view     *view // of a development client; set together with receives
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
// chained after its own, its adapter factory wrapped and the admin namespace excluded from
// packet previews (socketio.Options.PreviewExclude), because its packets carry credentials. It
// validates both arguments and starts nothing. Options that Instrument returned are not
// instrumented again: it returns an error for them.
//
// A factory of the application that wraps the returned one, or that the returned one wraps, has
// to pass on the context it received. Two instrumentations of one server are then found also
// when such a factory is between them: no namespace of the server can be created.
//
// A factory that falls back to another adapter when the first one fails belongs in opts.Adapter.
// Around the returned factory it builds an admin namespace that Start refuses: the call of the
// returned factory has failed, so the namespace is not bound to the Admin.
//
// The default ServerID is taken until Admin.Close.
func Instrument(opts socketio.Options, cfg Options) (socketio.Options, *Admin, error) {
	a := &Admin{next: opts.Adapter, release: func() {}, clients: make(map[*socketio.Socket]*client)}
	if opts.Adapter != nil && codeOf(opts.Adapter) == codeOf(a.adapter) {
		return socketio.Options{}, nil, errInstrumented
	}
	if a.next == nil {
		a.next = socketio.MemoryAdapter
	}
	limits, err := opts.Normalize()
	if err != nil {
		return socketio.Options{}, nil, err
	}
	if a.cfg, err = cfg.normalize(limits); err != nil {
		return socketio.Options{}, nil, err
	}
	// A credential is in the CONNECT, which has no preview in any namespace, and in the event
	// session, which only this hides. The caller keeps its slice.
	opts.PreviewExclude = append(slices.Clone(opts.PreviewExclude), a.cfg.Namespace)
	if _, err := opts.Normalize(); err != nil {
		return socketio.Options{}, nil, fmt.Errorf("admin: Namespace: %w", err)
	}
	a.limits, a.redact = limits, newRedactor(a.cfg, limits)
	a.maxMessage = min(limits.MaxEventBytes, largestMessage(limits.Engine)) - len(a.cfg.Namespace) - envelopeBytes
	a.maxRecord = min(limits.MaxEventBytes/2, a.maxMessage-envelopeBytes)
	if a.cfg.Mode == ModeDevelopment {
		a.counts.upgraded = a.upgraded
	}
	a.hostname, err = os.Hostname()
	if a.cfg.ServerID == "" { // last, because only Close gives it back
		if err != nil {
			return socketio.Options{}, nil, fmt.Errorf("admin: ServerID is required: %w", err)
		}
		if a.release, err = takeHostname(); err != nil {
			return socketio.Options{}, nil, err
		}
		a.cfg.ServerID = a.hostname
	}
	a.closing, a.end = context.WithCancel(context.Background())
	opts.Adapter = a.adapter
	opts.Engine.Hooks = engineio.ChainHooks(opts.Engine.Hooks, a.counts.hooks())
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

func takeHostname() (release func(), err error) {
	hostname.mu.Lock()
	defer hostname.mu.Unlock()
	if hostname.taken {
		return nil, errServerID
	}
	hostname.taken = true
	return sync.OnceFunc(func() {
		hostname.mu.Lock()
		defer hostname.mu.Unlock()
		hostname.taken = false
	}), nil
}

// sidKey is the key of the Engine.IO session ID in the context of a session, and so in that of
// its sockets.
type sidKey struct{}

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
			a.unbind(nsp)
		}
	}()
	log := nsp.Logger()
	authenticate := func(ctx context.Context, s *socketio.Socket, payload json.RawMessage) error {
		return a.authenticate(ctx, log, s, payload)
	}
	if err := errors.Join(nsp.Use(authenticate), nsp.OnConnect(a.connect), nsp.OnRaw(a.event)); err != nil {
		return nil, fmt.Errorf("admin: %w", err)
	}
	adapter, err := a.next(ctx, nsp)
	// Nothing here can fail from now on: nobody would close the adapter.
	built = err == nil && adapter != nil
	return adapter, err
}

// bind records that nsp gets the functions of the module. It refuses a namespace of another server
// than that of the namespaces it has, a namespace it has already, and every namespace after Start.
//
// A server creates the namespace again only when the earlier creation has failed. When that was in a
// factory of the application around that of the module, the module does not learn of it, and a call
// for the earlier namespace can still run or begin. So each call answers for its own namespace only,
// and Start takes the one that the server has.
func (a *Admin) bind(nsp *socketio.Namespace) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.srv != nil { // its server has the namespace
		return errBound
	}
	for other := range a.bound {
		if other == nsp || other.Hooks() != nsp.Hooks() { // each server has its own Hooks
			return errBound
		}
	}
	if a.bound == nil {
		a.bound = make(map[*socketio.Namespace]struct{})
	}
	a.bound[nsp] = struct{}{}
	return nil
}

// unbind forgets nsp, whose call of the factory has failed. After Start it does nothing.
func (a *Admin) unbind(nsp *socketio.Namespace) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.bound, nsp)
}

// Start creates the admin namespace of srv and admits clients. It fails when NewServer did
// not build srv from the options that Instrument returned, or when an earlier call
// succeeded; after a failure it can be called again. ctx bounds the creation of the
// namespace.
//
// It also returns the error of other options, each time, when a factory of the application
// around the returned one has built the namespace although the returned one failed, as a
// fallback does: see Instrument. The namespace then rejects every client.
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
	if err := a.start(srv, nsp); err != nil {
		return err
	}
	if a.cfg.DisableAuth {
		nsp.Logger().WarnContext(ctx, "admin: authentication disabled", "nsp", nsp.Name())
	}
	return nil
}

func (a *Admin) start(srv *socketio.Server, nsp *socketio.Namespace) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.startable(); err != nil {
		return err
	}
	if _, ok := a.bound[nsp]; !ok {
		return errForeign
	}
	a.srv, a.nsp, a.bound = srv, nsp, nil
	return nil
}

// startable is called with mu held.
func (a *Admin) startable() error {
	switch {
	case a.closed:
		return errClosed
	case a.srv != nil:
		return errStarted
	}
	return nil
}

// Close ends the admin clients, rejects later ones and gives the default ServerID back. A
// client gets a DISCONNECT, after which the UI does not connect again. The context of a command
// that runs ends, and what it has applied stays applied. Close returns when these clients, their
// commands and every goroutine of the module have ended, which for a client whose CONNECT is not
// answered yet is at the latest after socketio.Options.ConnectTimeout. It is
// idempotent and can be called before Start and after the end of the server. An Admin that was
// closed does not start again.
//
// It does not wait for a running AuthFunc or SessionStore, whose client is rejected when it
// returns. Do not call it from a hook, a log handler or an adapter of the server, nor from
// Options.RedactData, Options.RedactArguments or a MarshalJSON method of the data of a socket: the
// goroutine that it waits for can be the one that runs them.
func (a *Admin) Close() error {
	a.mu.Lock()
	a.closed = true
	open := make([]*socketio.Socket, 0, len(a.clients))
	for s := range a.clients {
		open = append(open, s)
	}
	a.mu.Unlock()
	a.end()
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
	return a.srv != nil && !a.closed
}

// server returns the server that Start got. It is not nil for an admin client.
func (a *Admin) server() *socketio.Server {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.srv
}

// mark records that s has passed the check, until its context ends. It returns a failure when the
// module admits no client, or no other one in development mode.
func (a *Admin) mark(s *socketio.Socket, c *client) *failure {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch {
	case a.srv == nil || a.closed:
		return &failure{reason: reasonNotStarted}
	case a.cfg.Mode == ModeDevelopment && len(a.clients) >= a.cfg.MaxDevelopmentClients:
		return &failure{reason: reasonTooMany}
	}
	a.clients[s] = c
	a.leaving.Add(1)
	context.AfterFunc(s.Context(), func() { // on a goroutine of its own
		defer a.leaving.Done()
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.clients, s)
		a.left(c)
	})
	return nil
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

var (
	sessionEvent = socketio.NewEvent[string]("session")
	configEvent  = socketio.NewEvent[config]("config")
)

// config is the argument of the event of that name.
type config struct {
	SupportedFeatures []string `json:"supportedFeatures"`
}

// connect is the OnConnect of the admin namespace. What it sends follows the CONNECT ack.
func (a *Admin) connect(ctx context.Context, s *socketio.Socket) error {
	c := a.marked(s)
	if c == nil {
		return errInvalidCredentials
	}
	if c.session != "" {
		if err := sessionEvent.Emit(ctx, s, c.session); err != nil {
			return err
		}
	}
	if err := configEvent.Emit(ctx, s, config{a.features()}); err != nil {
		return err
	}
	if a.cfg.Mode == ModeProduction { // else the worker sends it behind all_sockets
		if err := statsEvent.Emit(ctx, s, a.stats([]aggregated{})); err != nil {
			return err
		}
	}
	a.connected(s, c)
	return nil
}
