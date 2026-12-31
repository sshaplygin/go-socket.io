package migrate

import (
	"go/ast"
	"go/types"
)

const roomsAnchor = "rooms"

// rewriteRooms converts the names of rooms and the IDs of sockets, which are strings in v1 and
// have the type Room in v2, and discards the new errors as v1 did.
func rewriteRooms(s *source) {
	s.each(func(n ast.Node) {
		call, id, name := s.call(n)
		switch name {
		case "socketio.Conn.ID":
			s.claim(id)
			s.rewriteID(call)
		case "socketio.Conn.Join", "socketio.Conn.Leave":
			s.claim(id)
			f := s.find(mechanical, roomsAnchor, call, "%s takes values of type socketio.Room and returns an error, which v1 did not have", id.Name)
			s.discard(f, call)
			s.rewriteArguments(f, call)
		case "socketio.Conn.Disconnect":
			s.claim(id)
			if _, ok := s.parents[call].(*ast.ExprStmt); ok {
				s.discard(s.find(mechanical, connAnchor, call, "Disconnect returns an error, which v1 did not have"), call)
			}
		case "socketio.Conn.LeaveAll":
			s.claim(id)
			s.discard(s.find(mechanical, roomsAnchor, call, "LeaveAll returns an error, which v1 did not have"), call)
		case "socketio.Conn.To", "socketio.ServerNamespace.To", "socketio.ServerNamespace.Except", "socketio.Emitter.Except":
			if name == "socketio.Emitter.Except" && s.single(call.Fun.(*ast.SelectorExpr).X) {
				return // the message of one socket becomes a broadcast in v1
			}
			s.claim(id)
			f := s.find(mechanical, roomsAnchor, call, "%s takes values of type socketio.Room", id.Name)
			if name == "socketio.ServerNamespace.Except" {
				s.insert(f, id.Pos(), opening, "To().")
			}
			s.rewriteArguments(f, call)
		}
	})
}

// discard assigns the result of a statement to the blank identifier.
func (s *source) discard(f *finding, call *ast.CallExpr) {
	if _, ok := s.parents[call].(*ast.ExprStmt); ok {
		s.insert(f, call.Pos(), prefix, "_ = ")
	}
}

// rewriteID converts an ID to the string that v1 returned, unless it is used as a room.
func (s *source) rewriteID(call *ast.CallExpr) {
	switch parent := s.parents[call].(type) {
	case *ast.ExprStmt:
		return
	case *ast.CallExpr:
		if _, _, name := s.call(parent); takesRooms[name] {
			return
		}
		if b, ok := s.typeOf(parent.Fun).(*types.Basic); ok && b.Kind() == types.String && s.pass.TypesInfo.Types[parent.Fun].IsType() {
			return
		}
	}
	s.wrap(s.find(mechanical, roomsAnchor, call, "ID returns a socketio.SocketID"), call, "string(", ")")
}

var takesRooms = set("socketio.Conn.Join", "socketio.Conn.Leave", "socketio.Conn.To",
	"socketio.ServerNamespace.To", "socketio.ServerNamespace.Except", "socketio.Emitter.Except")

// rewriteArguments converts the arguments of a call from string to Room. A list that exists only
// at run time gets an undefined function, which the application writes.
func (s *source) rewriteArguments(f *finding, call *ast.CallExpr) {
	if len(call.Args) == 0 {
		return
	}
	_, several := s.typeOf(call.Args[0]).(*types.Tuple)
	if several || call.Ellipsis.IsValid() {
		last := call.Args[len(call.Args)-1]
		right := ")"
		if several {
			right = ")..."
		}
		s.wrap(f, last, todo+"rooms(", right)
		f.category = review
		f.message += ": convert the []string to []socketio.Room in place of " + todo + "rooms"
		return
	}
	for _, arg := range call.Args {
		if s.untyped(arg) {
			continue
		}
		if _, _, name := s.call(arg); name == "socketio.Conn.ID" {
			continue
		}
		s.wrap(f, arg, s.root(call)+"Room(", ")")
	}
}

// root returns the qualifier of the declarations of the root package at a node.
func (s *source) root(at ast.Node) string {
	return s.packageName(at.Pos(), v2Module, "socketio") + "."
}
