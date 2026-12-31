package migrate

import (
	"go/ast"
	"go/types"
)

// reportCORS reports a server that every origin can use with v1 and that refuses other origins
// with v2. A transport that sets CheckOrigin keeps its rule.
func (s *source) reportCORS(server *ast.CallExpr) {
	var transports *ast.CallExpr
	permissive := true
	for _, arg := range server.Args {
		engine, _, name := s.call(arg)
		if name != engineOptions {
			continue
		}
		for _, arg := range engine.Args {
			switch call, _, name := s.call(arg); name {
			case "engineio.WithCORS":
				permissive = !s.is(call.Args[0], false)
			case "engineio.WithTransports":
				transports = call
			}
		}
	}
	if !permissive || transports != nil && len(transports.Args) > 0 && !s.anyOpen(transports) {
		return
	}
	s.find(review, corsAnchor, server, "a browser of another origin loses access with v2: set CheckOrigin of the polling and websocket transports to allow it")
}

// anyOpen reports whether a polling or websocket transport has no CheckOrigin in a literal.
func (s *source) anyOpen(transports *ast.CallExpr) bool {
	for _, arg := range transports.Args {
		switch v1Type(s.typeOf(arg)) {
		case "polling.Transport", "websocket.Transport", "transport.Transport", "":
			if v1Type(s.typeOf(arg)) == "" && !transports.Ellipsis.IsValid() {
				continue // a transport type of the application
			}
			if !s.setsCheckOrigin(arg) {
				return true
			}
		}
	}
	return false
}

func (s *source) setsCheckOrigin(e ast.Expr) bool {
	lit, ok := s.literal(e)
	if !ok {
		return false
	}
	for _, elt := range lit.Elts {
		if kv, ok := elt.(*ast.KeyValueExpr); ok {
			if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "CheckOrigin" {
				return !s.pass.TypesInfo.Types[kv.Value].IsNil()
			}
		}
	}
	return false
}

// literal returns the composite literal that e is, points to, or has as a variable whose only
// value it is.
func (s *source) literal(e ast.Expr) (*ast.CompositeLit, bool) {
	switch e := ast.Unparen(e).(type) {
	case *ast.CompositeLit:
		return e, true
	case *ast.UnaryExpr:
		return s.literal(e.X)
	case *ast.Ident:
		v, ok := s.pass.TypesInfo.Uses[e].(*types.Var)
		if !ok {
			return nil, false
		}
		value := s.onlyValue(v)
		if value == nil {
			return nil, false
		}
		if id, ok := ast.Unparen(value).(*ast.Ident); ok && s.pass.TypesInfo.Uses[id] == v {
			return nil, false
		}
		return s.literal(value)
	}
	return nil, false
}

// onlyValue returns the only expression that the files assign to a variable, or nil.
func (s *source) onlyValue(v *types.Var) ast.Expr {
	var value ast.Expr
	assigned := 0
	s.each(func(n ast.Node) {
		switch n := n.(type) {
		case *ast.AssignStmt:
			for i, lhs := range n.Lhs {
				if id, ok := lhs.(*ast.Ident); ok && (s.pass.TypesInfo.Defs[id] == v || s.pass.TypesInfo.Uses[id] == v) {
					assigned++
					if len(n.Lhs) == len(n.Rhs) {
						value = n.Rhs[i]
					}
				}
			}
		case *ast.ValueSpec:
			for i, id := range n.Names {
				if s.pass.TypesInfo.Defs[id] == v && i < len(n.Values) && len(n.Values) == len(n.Names) {
					assigned++
					value = n.Values[i]
				}
			}
		}
	})
	if assigned != 1 {
		return nil
	}
	return value
}
