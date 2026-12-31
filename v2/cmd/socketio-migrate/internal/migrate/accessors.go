package migrate

import (
	"go/ast"
	"go/types"
)

const dataAnchor = "data"

// rewriteAccessors rewrites the emitters, the application data and the rooms of a socket, the
// name of its namespace and the size of a room.
func rewriteAccessors(s *source) {
	s.each(func(n ast.Node) {
		call, id, name := s.call(n)
		if call == nil {
			return
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return
		}
		switch name {
		case "socketio.Conn.Broadcast":
			s.claim(id)
			s.replace(s.find(mechanical, roomsAnchor, call, "Broadcast becomes To without rooms"), id.Pos(), id.End(), "To")
		case "socketio.Conn.Volatile":
			s.claim(id)
		case "socketio.Emitter.Volatile", "socketio.Emitter.Local":
			if !s.single(sel.X) {
				s.claim(id)
			}
		case "socketio.ServerNamespace.Volatile", "socketio.ServerNamespace.Local":
			s.claim(id)
			s.insert(s.find(mechanical, roomsAnchor, call, "%s belongs to the selection of a broadcast", id.Name), id.Pos(), opening, "To().")
		case "socketio.Conn.Context":
			s.claim(id)
			s.rewriteContext(call, sel)
		case "socketio.Conn.SetContext":
			s.claim(id)
			set := "SetData("
			if s.pass.TypesInfo.Types[call.Args[0]].IsNil() {
				set = "SetData[any]("
			}
			s.compose(s.find(mechanical, dataAnchor, call, "SetContext becomes SetData"), call, s.root(call)+set, s.socket(sel), ", ", call.Args[0], ")")
		case "socketio.Conn.Rooms":
			s.claim(id)
			f := s.find(mechanical, roomsAnchor, call, "Rooms returns values of type socketio.Room")
			if parent, ok := s.parents[call].(*ast.CallExpr); ok {
				if fun, ok := parent.Fun.(*ast.Ident); ok && s.pass.TypesInfo.Uses[fun] == types.Universe.Lookup("len") {
					return
				}
			}
			if _, ok := s.parents[call].(*ast.ExprStmt); !ok {
				s.wrap(f, call, "func() (names []string) {\nfor _, room := range ", " {\nnames = append(names, string(room))\n}\nreturn names\n}()")
			}
		case "socketio.Conn.Namespace":
			if on := s.namespaceAround(call); on != nil {
				s.claim(id)
				s.compose(s.find(mechanical, namespacesAnchor, call, "Namespace becomes the name of the namespace on which the handler is registered"), call, on, ".Name()")
			}
		case "socketio.Server.RoomLen":
			s.claim(id)
			f := s.find(mechanical, roomsAnchor, call, "RoomLen takes a context and returns an error, which v1 did not have")
			on := new(string)
			s.namespaceFor(sel.X, call.Args[0], sel.X, func(text string) { *on = text })
			s.compose(f, call, on, ".RoomLen(", s.contextAt(call, nil, false), ", ", s.room(call.Args[1]), ")")
			s.blank(f, call, true, "int")
		}
	})
}

// rewriteContext rewrites the value of SetContext, for which v2 has the generic function Data.
// Without a type assertion the value stays one of type any.
func (s *source) rewriteContext(call *ast.CallExpr, sel *ast.SelectorExpr) {
	f := s.find(mechanical, dataAnchor, call, "Context becomes Data")
	var n ast.Expr = call
	var t any = "any"
	if assertion, ok := s.parents[call].(*ast.TypeAssertExpr); ok && assertion.Type != nil {
		n, t = assertion, assertion.Type
	}
	s.compose(f, n, s.root(call)+"Data[", t, "](", s.socket(sel), ")")
	two := false
	switch parent := s.parents[n].(type) {
	case *ast.AssignStmt:
		two = len(parent.Lhs) == 2 && len(parent.Rhs) == 1
	case *ast.ValueSpec:
		two = len(parent.Names) == 2 && len(parent.Values) == 1
	case *ast.ExprStmt:
		return
	}
	if two {
		return
	}
	if n != ast.Expr(call) {
		f.category = review
		f.message += "; a value of another type gives the zero value here, where v1 had a panic"
	}
	if stmt, ok := s.parents[n].(*ast.AssignStmt); ok && len(stmt.Lhs) == 1 {
		s.insert(f, stmt.Lhs[0].End(), suffix, ", _")
		return
	}
	s.wrap(f, n, []any{"func() ", t, " {\ndata, _ := "}, "\nreturn data\n}()")
}
