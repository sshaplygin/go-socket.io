package migrate

import (
	"go/ast"
	"go/constant"
	"go/types"
	"strings"
)

const clientAnchor = "client"

// The Go client of v2 has no interface Conn. A callback gets the *Client or the *Socket on which it
// is registered, and an event handler a socketio.Endpoint, whose value that is. Elsewhere a Conn
// becomes a *Client when the package has no sockets of further namespaces, else it is ambiguous.

// localEvents are the events that a v1 client does not send.
var localEvents = set("connect", "connect_error", "connect_timeout", "connecting", "disconnect", "disconnecting", "error",
	"reconnect", "reconnect_attempt", "reconnect_error", "reconnect_failed", "reconnecting", "ping", "pong")

// alikeClient are the methods that the types of the v2 client have with the signature of v1, by the
// v1 type.
var alikeClient = map[string]map[string]bool{
	"client.Client": set("Close", "OnReconnect", "OnReconnectAttempt", "OnReconnectError", "OnReconnectFailed"),
	"client.Conn":   set("Close", "Connected"),
	"client.Socket": set("Connected"),
}

// clientCallback records in r the type that a registration on the Go client has in v2.
func (s *source) clientCallback(r *registration) {
	r.client = "Client"
	if t := s.receiver(r.call.Fun.(*ast.SelectorExpr)); v1Type(t) == "client.Socket" {
		r.client = "Socket"
	}
}

// findSockets reports whether the package has sockets of the Go client for further namespaces.
func (s *source) findSockets() {
	s.each(func(n ast.Node) {
		if id, ok := n.(*ast.Ident); ok && !s.sockets {
			name, _ := s.declaration(id)
			s.sockets = name == "client.Socket" || name == "client.Client.Socket"
		}
	})
}

func rewriteClient(s *source) {
	s.each(func(n ast.Node) {
		if id, ok := n.(*ast.Ident); ok {
			if name, ok := s.declaration(id); ok && name == "client.Conn" {
				s.claim(id)
				s.rewriteClientConn(id)
			}
		}
		if call, id, name := s.call(n); strings.HasPrefix(name, "client.") {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				s.rewriteClientCall(call, sel, id, name)
			}
		}
	})
	for conn, h := range s.peers {
		s.assertPeer(conn, h)
	}
	for _, f := range s.files {
		s.conversions(f.syntax, s.checkClientConversion)
	}
}

func (s *source) rewriteClientConn(id *ast.Ident) {
	node := s.qualified(id)
	if h := s.peerOf(node); h != nil {
		if h.of.event != nil && !h.stays {
			f := s.find(mechanical, clientAnchor, node, "client.Conn becomes socketio.Endpoint, which has the emits only")
			s.replace(f, node.Pos(), node.End(), s.root(node)+"Endpoint")
			return
		}
		f := s.find(mechanical, clientAnchor, node, "client.Conn becomes *client.%s", h.of.client)
		s.pointTo(f, node)
		s.replace(f, id.Pos(), id.End(), h.of.client)
		return
	}
	use := s.interfaceOnly(node)
	if field, ok := s.parents[node].(*ast.Field); ok && use == "" && len(field.Names) == 0 {
		if _, ok := s.parents[s.parents[field]].(*ast.StructType); ok {
			use = "embedded"
		}
	}
	switch {
	case use != "":
		s.find(unsupported, clientAnchor, node, "client.Conn has no counterpart in v2 that can be %s", use)
	case s.sockets:
		s.find(unsupported, clientAnchor, node, "client.Conn can be the client or a socket of another namespace: write *client.Client, *client.Socket or, for the emits, socketio.Endpoint")
	default:
		f := s.find(review, clientAnchor, node, "client.Conn becomes *client.Client, which goes on with the next connection, where a Conn ended with its own")
		s.pointTo(f, node)
		s.replace(f, id.Pos(), id.End(), renamed["client.Conn"])
	}
}

// peerOf returns the client callback whose first parameter has the type at a node, or nil.
func (s *source) peerOf(node ast.Node) *handler {
	field, ok := s.parents[node].(*ast.Field)
	if !ok {
		return nil
	}
	kind, ok := s.parents[s.parents[field]].(*ast.FuncType)
	if !ok || kind.Params.List[0] != field {
		return nil
	}
	if h := s.handlers[s.parents[kind]]; h != nil && h.of.client != "" {
		return h
	}
	return nil
}

// assertPeer gives the uses of the Endpoint of an event handler that need more than the emits the type
// of its value.
func (s *source) assertPeer(conn types.Object, h *handler) {
	if h.of.event == nil || h.stays {
		return
	}
	for _, id := range s.usesOf(h.of.fn, conn) {
		switch parent := s.parents[id].(type) {
		case *ast.SelectorExpr:
			if parent.Sel.Name == "Emit" || parent.Sel.Name == "Send" {
				continue
			}
		case *ast.BinaryExpr, *ast.AssignStmt:
			continue
		}
		f := s.find(mechanical, clientAnchor, id, "the socketio.Endpoint of the handler is the *client.%s", h.of.client)
		s.wrap(f, id, "", ".("+s.clientType(id, h.of.client)+")")
	}
}

// clientType returns the source of a pointer to a type of the v2 client at a node.
func (s *source) clientType(at ast.Node, name string) string {
	return "*" + s.packageName(at.Pos(), v2Module+"/client", "client") + "." + name
}

// peerType returns the type that a value of type client.Conn has in v2, or "" when that is not known.
func (s *source) peerType(e ast.Expr) string {
	if id, ok := ast.Unparen(e).(*ast.Ident); ok {
		if h := s.peers[s.pass.TypesInfo.Uses[id]]; h != nil {
			return h.of.client
		}
	}
	if s.sockets {
		return ""
	}
	return "Client"
}

func (s *source) rewriteClientCall(call *ast.CallExpr, sel *ast.SelectorExpr, id *ast.Ident, name string) {
	rename := func(to, format string, args ...any) {
		s.claim(id)
		s.replace(s.find(mechanical, clientAnchor, call, format, args...), id.Pos(), id.End(), to)
	}
	peer := ""
	if strings.HasPrefix(name, "client.Conn.") {
		peer = s.peerType(sel.X)
	}
	switch name {
	case "client.New":
		for i, arg := range call.Args {
			if option, id, name := s.call(arg); name == "client.WithPerMessageDeflate" && s.is(option.Args[0], false) {
				s.claim(id)
				s.removeOption(s.find(mechanical, clientAnchor, option, "WithPerMessageDeflate goes away: v2 does not compress"), call.Args, i)
			}
		}
	case "client.WithTransports":
		if len(call.Args) > 1 || call.Ellipsis.IsValid() {
			s.find(review, clientAnchor, call, "the client of v2 opens the last transport of the list, tries the ones before it when that fails and does not upgrade")
		}
	case "client.Client.Connect", "client.Socket.Connect":
		s.claim(id)
		f := s.find(review, clientAnchor, call, "Connect takes a context and returns after the server has accepted the namespace, or with its rejection as the error")
		s.insert(f, call.Rparen, opening, s.clientContext(call, false)...)
	case "client.Client.Socket":
		if v := s.value(call.Args[0]); v != nil && v.Kind() == constant.String && strings.Contains(constant.StringVal(v), "?") {
			return // v2 has no query of a namespace
		}
		s.claim(id)
		s.find(review, clientAnchor, call, "a socket needs its own Connect: Client.Connect of v2 connects the namespace of the address only")
	case "client.Client.OnConnect", "client.Client.OnDisconnect", "client.Client.OnError",
		"client.Socket.OnConnect", "client.Socket.OnDisconnect", "client.Socket.OnError":
		if s.pass.TypesInfo.Types[call.Args[0]].IsNil() {
			s.claim(id) // it removes the callback, as in v1
		}
	case "client.Socket.Close":
		rename("Disconnect", "Close of a socket becomes Disconnect")
	case "client.Socket.Namespace":
		rename("Name", "Namespace of a socket becomes Name")
	case "client.Socket.ID", "client.Conn.ID":
		if peer == "" && name == "client.Conn.ID" {
			return
		}
		s.claim(id)
		if _, ok := s.parents[call].(*ast.ExprStmt); ok {
			return
		}
		f := s.find(mechanical, clientAnchor, call, "ID returns a socketio.SocketID")
		if h := s.handlerIn(call, true); h != nil && h.of.id.Name == "OnDisconnect" {
			f.category = review
			f.message += ", which is empty here: the connection has ended"
		}
		s.wrap(f, call, "string(", ")")
	case "client.Conn.Connected", "client.Conn.Volatile":
		if peer != "" {
			s.claim(id)
		}
	case "client.Conn.Close":
		if peer == "Client" {
			s.claim(id)
		}
	case "client.Conn.Namespace":
		if peer == "Socket" {
			rename("Name", "Namespace of a socket becomes Name")
		}
	case "client.Conn.Disconnect":
		if peer == "" || peer == "Client" && s.sockets {
			return
		}
		s.claim(id)
		f := s.find(mechanical, clientAnchor, call, "Disconnect returns an error, which v1 did not have")
		if peer == "Client" {
			f.message = "Disconnect becomes Close: the client has no other namespace"
			s.replace(f, id.Pos(), id.End(), "Close")
		}
		s.discard(f, call)
	}
}

// checkClientConversion reports the values of the v1 client that become ones of an interface that the
// type of v2 does not implement.
func (s *source) checkClientConversion(e ast.Expr, to types.Type) {
	from := v1Type(s.typeOf(e))
	alike, ok := alikeClient[from]
	if !ok || to == nil || !types.IsInterface(to) || v1Type(to) != "" {
		return
	}
	if _, param := types.Unalias(to).(*types.TypeParam); param {
		return
	}
	i := to.Underlying().(*types.Interface)
	for n := range i.NumMethods() {
		if name := i.Method(n).Name(); !alike[name] || from == "client.Conn" && name == "Close" && s.peerType(e) == "Socket" {
			s.find(unsupported, clientAnchor, e, "the value of v2 for a %s does not implement %s: write an adapter", from, s.typeText(to))
			return
		}
	}
}
