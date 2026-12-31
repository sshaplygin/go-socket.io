package migrate

import (
	"go/ast"
	"go/types"
)

const connAnchor = "conn"

// rewriteConn turns the interface Conn into the pointer type *Socket. It reports the types and
// the conversions that work with an interface only.
func rewriteConn(s *source) {
	s.each(func(n ast.Node) {
		id, ok := n.(*ast.Ident)
		if !ok {
			return
		}
		s.renameEmbedded(id)
		if name, ok := s.declaration(id); ok && name == "socketio.Conn" {
			s.claim(id)
			s.rewriteConnType(id)
		}
	})
	for _, f := range s.files {
		s.conversions(f.syntax, s.checkConversion)
	}
	s.writeAdapters()
	s.checkInstances()
	s.checkAssertions()
}

func (s *source) rewriteConnType(id *ast.Ident) {
	node := s.qualified(id)
	if use := s.interfaceOnly(node); use != "" {
		s.find(unsupported, connAnchor, node, "socketio.Conn is a pointer type in v2, *socketio.Socket, and cannot be %s", use)
		return
	}
	f := s.find(mechanical, connAnchor, node, "socketio.Conn becomes *socketio.Socket")
	s.pointTo(f, node)
	s.replace(f, id.Pos(), id.End(), renamed["socketio.Conn"])
}

// pointTo puts the star of a pointer type in front of the name of a type.
func (s *source) pointTo(f *finding, node ast.Expr) {
	left, right := "*", ""
	switch parent := s.parents[node].(type) {
	case *ast.CallExpr:
		if parent.Fun == node {
			left, right = "(*", ")"
		}
	case *ast.SelectorExpr:
		left, right = "(*", ")"
	}
	s.wrap(f, node, left, right)
}

// interfaceOnly returns the use of the name of an interface type that a pointer type does not
// have, or "".
func (s *source) interfaceOnly(node ast.Expr) string {
	switch parent := s.parents[node].(type) {
	case *ast.TypeSpec:
		if !parent.Assign.IsValid() && parent.Type == node {
			return "the underlying type of a type with methods"
		}
	case *ast.Field:
		list, _ := s.parents[parent].(*ast.FieldList)
		switch holder := s.parents[list].(type) {
		case *ast.InterfaceType:
			return "embedded in an interface"
		case *ast.FuncType:
			if holder.TypeParams == list {
				return "a constraint"
			}
		case *ast.TypeSpec:
			return "a constraint"
		}
	case *ast.BinaryExpr, *ast.UnaryExpr:
		return "a term of a constraint"
	}
	return ""
}

// renameEmbedded renames a reference to the field Conn of a struct that embeds socketio.Conn,
// because the field takes the name of the new type.
func (s *source) renameEmbedded(id *ast.Ident) {
	field, ok := s.pass.TypesInfo.Uses[id].(*types.Var)
	if !ok || !field.IsField() || !field.Embedded() || field.Name() != "Conn" || !isConn(field.Type()) || s.aliased(field) {
		return
	}
	f := s.find(mechanical, connAnchor, id, "the field of the embedded socketio.Conn becomes Socket")
	s.replace(f, id.Pos(), id.End(), "Socket")
}

// aliased reports whether an embedded field of this package has its name from an alias of a v1
// type, which stays.
func (s *source) aliased(field *types.Var) bool {
	if field.Pkg() != s.pass.Pkg {
		return false
	}
	for id, def := range s.pass.TypesInfo.Defs {
		if def == field {
			_, ok := s.declaration(id)
			return !ok
		}
	}
	return false
}

// alike are the methods that *Socket of v2 has with the signature of Conn.
var alike = set("Close", "Connected", "Handshake", "LocalAddr", "RemoteAddr", "RemoteHeader", "URL")

// satisfied reports whether *Socket of v2 implements an interface that Conn implements.
func satisfied(t types.Type) bool {
	i := t.Underlying().(*types.Interface)
	for n := range i.NumMethods() {
		if !alike[i.Method(n).Name()] {
			return false
		}
	}
	return true
}

func (s *source) checkConversion(e ast.Expr, to types.Type) {
	from := s.typeOf(e)
	if from == nil || to == nil || types.Identical(from, to) {
		return
	}
	if _, ok := types.Unalias(to).(*types.TypeParam); ok {
		return
	}
	switch {
	case isConn(to):
		if b, ok := from.(*types.Basic); !ok || b.Kind() != types.UntypedNil {
			s.find(unsupported, connAnchor, e, "socketio.Conn is a struct type in v2, which %s cannot stand for", s.typeText(from))
		}
	case isConn(from) && types.IsInterface(to) && v1Type(to) == "" && !satisfied(to):
		if named, ok := s.adaptable(e, to); ok {
			s.adapt(e, named)
			return
		}
		s.find(unsupported, connAnchor, e, "*socketio.Socket of v2 does not implement %s: write an adapter", s.typeText(to))
	}
}

// checkAssertions reports the type assertions to Conn of an interface that *Socket does not
// implement: its values are adapters.
func (s *source) checkAssertions() {
	check := func(from ast.Expr, to ast.Expr) {
		if t := s.typeOf(from); isConn(s.typeOf(to)) && !satisfied(t) {
			s.find(unsupported, connAnchor, to, "*socketio.Socket of v2 does not implement %s, whose value is no socket", s.typeText(t))
		}
	}
	s.each(func(n ast.Node) {
		switch n := n.(type) {
		case *ast.TypeAssertExpr:
			if n.Type != nil {
				check(n.X, n.Type)
			}
		case *ast.CaseClause:
			if stmt, ok := s.parents[s.parents[n]].(*ast.TypeSwitchStmt); ok {
				var x ast.Expr
				ast.Inspect(stmt.Assign, func(n ast.Node) bool {
					if a, ok := n.(*ast.TypeAssertExpr); ok && x == nil {
						x = a.X
					}
					return x == nil
				})
				for _, e := range n.List {
					check(x, e)
				}
			}
		}
	})
}

// checkInstances reports the type arguments Conn whose constraint *Socket does not satisfy.
func (s *source) checkInstances() {
	s.each(func(n ast.Node) {
		id, ok := n.(*ast.Ident)
		if !ok {
			return
		}
		instance, ok := s.pass.TypesInfo.Instances[id]
		if !ok {
			return
		}
		var params *types.TypeParamList
		switch t := s.pass.TypesInfo.Uses[id].Type().(type) {
		case *types.Signature:
			params = t.TypeParams()
		case *types.Named:
			params = t.TypeParams()
		}
		for i := range min(params.Len(), instance.TypeArgs.Len()) {
			if constraint := params.At(i).Constraint(); isConn(instance.TypeArgs.At(i)) && !satisfied(constraint) {
				s.find(unsupported, connAnchor, s.qualified(id), "*socketio.Socket of v2 does not satisfy %s", s.typeText(constraint))
			}
		}
	})
}

func (s *source) typeText(t types.Type) string {
	return types.TypeString(t, func(p *types.Package) string {
		if p == s.pass.Pkg {
			return ""
		}
		return p.Name()
	})
}

// conversions calls visit for the expressions below root that are converted to another type by
// a conversion, an assignment, a call, a return, a composite literal, a send or an index.
func (s *source) conversions(root ast.Node, visit func(e ast.Expr, to types.Type)) {
	ast.Inspect(root, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			s.arguments(n, visit)
		case *ast.AssignStmt:
			if len(n.Lhs) == len(n.Rhs) {
				for i, e := range n.Rhs {
					visit(e, s.typeOf(n.Lhs[i]))
				}
			}
		case *ast.ValueSpec:
			if n.Type != nil {
				for _, e := range n.Values {
					visit(e, s.typeOf(n.Type))
				}
			}
		case *ast.ReturnStmt:
			s.returned(n, visit)
		case *ast.SendStmt:
			if c, ok := s.typeOf(n.Chan).Underlying().(*types.Chan); ok {
				visit(n.Value, c.Elem())
			}
		case *ast.IndexExpr:
			if t := s.typeOf(n.X); t != nil {
				if m, ok := t.Underlying().(*types.Map); ok {
					visit(n.Index, m.Key())
				}
			}
		case *ast.CompositeLit:
			s.elements(n, visit)
		}
		return true
	})
}

func (s *source) arguments(call *ast.CallExpr, visit func(ast.Expr, types.Type)) {
	fun := s.pass.TypesInfo.Types[call.Fun]
	if fun.IsType() {
		if len(call.Args) == 1 {
			visit(call.Args[0], fun.Type)
		}
		return
	}
	sig, ok := types.Unalias(s.typeOf(call.Fun)).Underlying().(*types.Signature)
	if !ok {
		return
	}
	for i, e := range call.Args {
		last := sig.Params().Len() - 1
		switch {
		case sig.Variadic() && i >= last:
			t := sig.Params().At(last).Type()
			if elem, ok := t.Underlying().(*types.Slice); ok && !call.Ellipsis.IsValid() {
				t = elem.Elem()
			}
			visit(e, t)
		case i <= last:
			visit(e, sig.Params().At(i).Type())
		}
	}
}

func (s *source) returned(stmt *ast.ReturnStmt, visit func(ast.Expr, types.Type)) {
	kind, _ := functionType(s.function(stmt))
	if kind == nil || kind.Results == nil {
		return
	}
	var results []types.Type
	for _, field := range kind.Results.List {
		for range max(1, len(field.Names)) {
			results = append(results, s.typeOf(field.Type))
		}
	}
	if len(results) == len(stmt.Results) {
		for i, e := range stmt.Results {
			visit(e, results[i])
		}
	}
}

func (s *source) elements(lit *ast.CompositeLit, visit func(ast.Expr, types.Type)) {
	for i, e := range lit.Elts {
		kv, keyed := e.(*ast.KeyValueExpr)
		if keyed {
			e = kv.Value
		}
		switch t := deref(s.typeOf(lit)).Underlying().(type) {
		case *types.Struct:
			if keyed {
				if key, ok := kv.Key.(*ast.Ident); ok && s.pass.TypesInfo.Uses[key] != nil {
					visit(e, s.pass.TypesInfo.Uses[key].Type())
				}
			} else if i < t.NumFields() {
				visit(e, t.Field(i).Type())
			}
		case *types.Map:
			visit(kv.Key, t.Key())
			visit(e, t.Elem())
		case *types.Slice:
			visit(e, t.Elem())
		case *types.Array:
			visit(e, t.Elem())
		}
	}
}
