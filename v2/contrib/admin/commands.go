package admin

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// The names of the commands, as the UI sends them.
const (
	commandJoin       = "join"
	commandLeave      = "leave"
	commandDisconnect = "_disconnect"
	commandEmit       = "emit"
)

// The values of reason in the record of an ignored command (docs/ADMIN_UI.md, Log records).
const (
	ignoredReadOnly    = "read-only"
	ignoredName        = "unknown command"
	ignoredArguments   = "arguments"
	ignoredNamespace   = "unknown namespace"
	ignoredAdmin       = "admin namespace"
	ignoredUnsupported = "unsupported"
)

// features returns the features that config announces, in the order of the pinned
// instrumentation.
func (a *Admin) features() []string {
	var list []string
	if a.cfg.AllowCommands {
		list = append(list, "EMIT")
		if a.namespace().Commands() != nil { // the UI selects one socket by a room filter too
			list = append(list, "JOIN", "LEAVE", "DISCONNECT", "MJOIN", "MLEAVE", "MDISCONNECT")
		}
	}
	list = append(list, "AGGREGATED_EVENTS")
	if a.cfg.Mode == ModeDevelopment {
		list = append(list, "ALL_EVENTS")
	}
	return list
}

// command is a command whose arguments are complete.
type command struct {
	name   string
	target string // the namespace, with its slash
	room   string // of join and leave
	filter string // a room, or "" for the whole namespace

	closeSession bool             // of _disconnect
	event        string           // of emit
	args         parser.Arguments // of emit, behind the event name
}

// parseCommand returns the command of an event, or why it is ignored.
func parseCommand(name string, args parser.Arguments) (c command, ignored string) {
	c.name = name
	target, ok := argument[string](args, 0)
	c.target = target
	if !strings.HasPrefix(c.target, "/") { // as Server.Namespace
		c.target = "/" + c.target
	}
	filter := 2 // its index
	switch name {
	case commandJoin, commandLeave:
		c.room, _ = argument[string](args, 1)
		ok = ok && c.room != ""
	case commandDisconnect:
		var is bool
		c.closeSession, is = argument[bool](args, 1)
		ok = ok && is
	case commandEmit:
		filter = 1
		c.event, _ = argument[string](args, 2)
		ok = ok && c.event != ""
	default:
		return command{}, ignoredName
	}
	if filter < len(args.Values) && string(args.Values[filter]) != "null" {
		var is bool
		c.filter, is = argument[string](args, filter)
		ok = ok && is
	}
	if ok && name == commandEmit {
		var err error
		c.args, err = args.Slice(3, len(args.Values))
		ok = err == nil
	}
	if !ok {
		return command{}, ignoredArguments
	}
	return c, ""
}

// argument returns the argument i of an event when it is there and a T. null is no T.
func argument[T any](args parser.Arguments, i int) (value T, ok bool) {
	if i >= len(args.Values) {
		return value, false
	}
	var p *T
	if json.Unmarshal(args.Values[i], &p) != nil || p == nil {
		return value, false
	}
	return *p, true
}

// maxCommandName bounds the name of an ignored command in its record, in bytes.
const maxCommandName = 64

// clip returns text cut to limit bytes, without a part of a character at the end.
func clip(text string, limit int) string {
	if len(text) > limit {
		text = strings.ToValidUTF8(text[:limit], "")
	}
	return text
}

// event is the OnRaw of the admin namespace: it runs the commands of a client, which come one
// after another. None is answered.
func (a *Admin) event(ctx context.Context, s *socketio.Socket, e socketio.RawEvent) error {
	run, done := a.begin(ctx, s)
	if run == nil {
		return s.Disconnect()
	}
	defer done()
	log := a.namespace().Logger()
	c, ignored := command{}, ignoredReadOnly // for every event, whatever its name and arguments are
	if a.cfg.AllowCommands {
		c, ignored = parseCommand(e.Name, e.Args)
	}
	var nsp *socketio.Namespace
	if ignored == "" {
		nsp, ignored = a.target(run, c)
	}
	if ignored != "" {
		log.DebugContext(ctx, "admin: command ignored", "sid", ctx.Value(sidKey{}), "command", clip(e.Name, maxCommandName), "reason", ignored)
		return nil
	}
	sockets, err := c.run(run, nsp)
	args := []any{"sid", ctx.Value(sidKey{}), "command", c.name, "target", c.target, "room", c.room, "filter", c.filter, "sockets", sockets}
	if err != nil {
		log.WarnContext(ctx, "admin: command failed", append(args, "err", err)...)
		return nil
	}
	log.InfoContext(ctx, "admin: command", args...)
	return nil
}

// begin returns the context of one command of s, or nil when s is no admin client. The context
// ends after CommandTimeout or with Close, which waits for done, and not with s: a client can
// disconnect itself together with others.
func (a *Admin) begin(ctx context.Context, s *socketio.Socket) (run context.Context, done func()) {
	if !s.Connected() { // as marked
		return nil, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.clients[s] == nil {
		return nil, nil
	}
	a.leaving.Add(1) // the entry of s in clients keeps it above zero until here
	run, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.cfg.CommandTimeout)
	stop := context.AfterFunc(a.closing, cancel)
	return run, func() {
		stop()
		cancel()
		a.leaving.Done()
	}
}

// target returns the namespace that c selects, or why c is ignored. It creates none, also when a
// dynamic one is removed meanwhile: Server.Namespace starts no creation for a context that has ended.
// One that it finds is permanent from then on.
func (a *Admin) target(ctx context.Context, c command) (nsp *socketio.Namespace, ignored string) {
	srv := a.server()
	if !slices.ContainsFunc(srv.Namespaces(), func(n socketio.NamespaceInfo) bool { return n.Name == c.target }) {
		return nil, ignoredNamespace
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	nsp, err := srv.Namespace(ended, c.target)
	switch {
	case err != nil: // it is no longer registered, or the server is shutting down
		return nil, ignoredNamespace
	case c.name == commandEmit && c.target == a.cfg.Namespace:
		return nil, ignoredAdmin
	case c.name != commandEmit && nsp.Commands() == nil:
		return nil, ignoredUnsupported
	}
	return nsp, ""
}

// run executes c and returns the number of local sockets that it was applied to, also with an
// error.
func (c command) run(ctx context.Context, nsp *socketio.Namespace) (sockets int, err error) {
	var filter []socketio.Room
	if c.filter != "" {
		filter = []socketio.Room{socketio.Room(c.filter)}
	}
	if c.name == commandEmit {
		p, err := parser.EventPacket(c.target, nil, c.event, c.args)
		if err != nil {
			return 0, err
		}
		result, err := nsp.To(filter...).SendPacket(ctx, p)
		return result.LocalRecipients, err
	}
	selected, rooms := socketio.BroadcastOptions{Rooms: filter}, []socketio.Room{socketio.Room(c.room)}
	var result socketio.CommandResult
	switch commander := nsp.Commands(); c.name {
	case commandJoin:
		result, err = commander.SocketsJoin(ctx, selected, rooms)
	case commandLeave:
		result, err = commander.SocketsLeave(ctx, selected, rooms)
	case commandDisconnect:
		result, err = commander.DisconnectSockets(ctx, selected, c.closeSession)
	}
	return result.LocalSockets, err
}
