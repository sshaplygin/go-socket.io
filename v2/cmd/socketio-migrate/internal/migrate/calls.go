package migrate

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"
)

// fallible adapts the statement around a call whose v2 form returns an error after its result,
// where the v1 form returned the result alone. The error is returned when the innermost function
// has an error as its last result, else the statement ends with a panic. base names a variable
// for the result, and result is its v2 type.
func (s *source) fallible(f *finding, call *ast.CallExpr, base string, result func(pos token.Pos) string) {
	stmt, _ := s.parents[call].(ast.Stmt)
	if spec, ok := s.parents[call].(*ast.ValueSpec); ok && len(spec.Names) == 1 && spec.Type == nil && s.listOf(s.parents[s.parents[spec]]) != nil {
		if decl := s.parents[spec].(*ast.GenDecl); !decl.Lparen.IsValid() {
			stmt = s.parents[decl].(ast.Stmt)
			err := s.fresh(stmt, stmt.Pos(), "err") // a declaration with var cannot share it
			s.insert(f, spec.Names[0].End(), closing, ", "+err)
			s.check(f, stmt, err)
			return
		}
	}
	if stmt != nil && s.listOf(stmt) != nil {
		switch stmt := stmt.(type) {
		case *ast.ExprStmt:
			s.insert(f, stmt.Pos(), prefix, "if _, err := ")
			s.insert(f, stmt.End(), after, "; err != nil {\n"+s.failure(f, stmt, "err")+"\n}")
			return
		case *ast.AssignStmt:
			if len(stmt.Lhs) != 1 {
				break
			}
			err, declared := s.errorName(stmt)
			if blank, ok := stmt.Lhs[0].(*ast.Ident); !declared && ok && blank.Name == "_" {
				s.replace(f, stmt.TokPos, stmt.TokPos+1, ":=")
			} else if !declared && stmt.Tok == token.ASSIGN {
				s.insert(f, stmt.Pos(), before, "var "+err+" error\n")
			}
			s.insert(f, stmt.Lhs[0].End(), closing, ", "+err)
			s.check(f, stmt, err)
			return
		}
	}
	if stmt := s.movable(call); stmt != nil {
		// The call moves ahead of its statement, whose start is written again behind it.
		start := s.textBetween(stmt.Pos(), call.Pos())
		variable := s.fresh(stmt, stmt.Pos(), base)
		err, _ := s.errorName(stmt)
		s.replace(f, stmt.Pos(), call.Pos(), variable+", "+err+" := ")
		s.insert(f, call.End(), after, "\n"+s.checkText(f, stmt, err)+"\n"+start+variable)
		return
	}
	panics(f)
	s.wrap(f, call, "func() "+result(call.Pos())+" {\n"+base+", err := ", "\nif err != nil {\npanic(err)\n}\nreturn "+base+"\n}()")
}

// checked adapts the statement of a call whose v2 form returns an error and whose v1 form had no
// result.
func (s *source) checked(f *finding, call *ast.CallExpr) {
	if stmt, ok := s.parents[call].(*ast.ExprStmt); ok && s.listOf(stmt) != nil {
		s.insert(f, stmt.Pos(), prefix, "if err := ")
		s.insert(f, stmt.End(), suffix, "; err != nil {\n"+s.failure(f, stmt, "err")+"\n}")
		return
	}
	panics(f)
	s.wrap(f, call, "func() {\nif err := ", "; err != nil {\npanic(err)\n}\n}()")
}

// blank adapts the code around a call whose v2 form has two results in place of the one of type
// kind that v1 had: the first of them, or the second one, takes its place.
func (s *source) blank(f *finding, call *ast.CallExpr, first bool, kind string) {
	add := func(name ast.Expr) {
		if first {
			s.insert(f, name.End(), suffix, ", _")
		} else {
			s.insert(f, name.Pos(), prefix, "_, ")
		}
	}
	switch parent := s.parents[call].(type) {
	case *ast.ExprStmt:
		s.insert(f, call.Pos(), prefix, "_, _ = ")
		return
	case *ast.GoStmt, *ast.DeferStmt:
		return
	case *ast.AssignStmt:
		if len(parent.Lhs) == 1 {
			add(parent.Lhs[0])
			return
		}
	case *ast.ValueSpec:
		if len(parent.Names) == 1 && parent.Type == nil {
			add(parent.Names[0])
			return
		}
	}
	if first {
		s.wrap(f, call, "func() "+kind+" {\nvalue, _ := ", "\nreturn value\n}()")
	} else {
		s.wrap(f, call, "func() "+kind+" {\n_, err := ", "\nreturn err\n}()")
	}
}

// movable returns the statement around a call when the call can run ahead of the rest of it: the
// statement runs the call exactly once, and nothing in front of the call has an effect or needs
// an edit.
func (s *source) movable(call *ast.CallExpr) ast.Stmt {
	var n ast.Node = call
	for {
		parent := s.parents[n]
		switch p := parent.(type) {
		case *ast.BinaryExpr:
			if (p.Op == token.LAND || p.Op == token.LOR) && p.Y == n {
				return nil
			}
		case *ast.ReturnStmt, *ast.AssignStmt, *ast.DeclStmt, *ast.ExprStmt, *ast.SendStmt:
			stmt := parent.(ast.Stmt)
			if s.listOf(stmt) == nil || !s.idle(stmt, call.Pos()) {
				return nil
			}
			return stmt
		case ast.Expr, *ast.ValueSpec, *ast.GenDecl:
			if _, ok := p.(*ast.FuncLit); ok {
				return nil
			}
		default:
			return nil
		}
		n = parent
	}
}

// idle reports whether the part of a statement in front of pos calls nothing, receives nothing
// and does not use v1.
func (s *source) idle(stmt ast.Stmt, pos token.Pos) bool {
	ok := true
	ast.Inspect(stmt, func(n ast.Node) bool {
		if n == nil || n.Pos() >= pos {
			return false
		}
		switch n := n.(type) {
		case *ast.CallExpr:
			ok = ok && n.End() > pos // it gets the result of the call as an argument
		case *ast.UnaryExpr:
			ok = ok && n.Op != token.ARROW
		case *ast.FuncLit:
			ok = false
		case *ast.Ident:
			if _, v1 := s.declaration(n); v1 {
				ok = false
			}
		}
		return ok
	})
	return ok
}

// listOf returns the statement list that holds n, or nil.
func (s *source) listOf(n ast.Node) []ast.Stmt {
	stmt, ok := n.(ast.Stmt)
	if !ok {
		return nil
	}
	list := statements(s.parents[n])
	for _, other := range list {
		if other == stmt {
			switch s.parents[s.parents[n]].(type) {
			case *ast.SwitchStmt, *ast.TypeSwitchStmt, *ast.SelectStmt:
				if _, ok := s.parents[n].(*ast.BlockStmt); ok {
					return nil
				}
			}
			return list
		}
	}
	return nil
}

func statements(n ast.Node) []ast.Stmt {
	switch n := n.(type) {
	case *ast.BlockStmt:
		return n.List
	case *ast.CaseClause:
		return n.Body
	case *ast.CommClause:
		return n.Body
	}
	return nil
}

// check adds the check of the error of a statement behind it and behind a comment on its last
// line.
func (s *source) check(f *finding, stmt ast.Stmt, err string) {
	s.insert(f, s.lineEnd(stmt.End()), after, "\n"+s.checkText(f, stmt, err))
}

func (s *source) checkText(f *finding, at ast.Node, err string) string {
	return "if " + err + " != nil {\n" + s.failure(f, at, err) + "\n}"
}

// lineEnd returns the end of a comment that starts behind pos on the same line and ends the
// line, else pos.
func (s *source) lineEnd(pos token.Pos) token.Pos {
	f := s.fileOf(pos)
	for _, group := range f.syntax.Comments {
		for _, c := range group.List {
			if c.Pos() >= pos && strings.HasPrefix(c.Text, "//") && f.token.Line(c.Pos()) == f.token.Line(pos) {
				if strings.TrimSpace(s.textBetween(pos, c.Pos())) == "" {
					return c.End()
				}
				return pos
			}
		}
	}
	return pos
}

// failure returns the statement that handles the error of a call at a node.
func (s *source) failure(f *finding, at ast.Node, err string) string {
	if values, ok := s.zeros(at); ok {
		return "return " + strings.Join(append(values, err), ", ")
	}
	panics(f)
	return "panic(" + err + ")"
}

// panics makes the finding one to review.
func panics(f *finding) {
	const note = "; v1 could not fail here: return the error instead of the panic"
	f.category = review
	if !strings.HasSuffix(f.message, note) {
		f.message += note
	}
}

// zeros returns the zero values of the results of the innermost function around n in front of a
// last result of type error.
func (s *source) zeros(n ast.Node) ([]string, bool) {
	fn := s.function(n)
	kind, _ := functionType(fn)
	h := s.handlers[fn]
	if h != nil && h.adds && kind.Results == nil {
		return nil, true
	}
	if kind == nil || kind.Results == nil {
		return nil, false
	}
	var values []string
	for _, field := range kind.Results.List {
		value, ok := s.zero(field.Type)
		if !ok {
			return nil, false
		}
		for range max(1, len(field.Names)) {
			values = append(values, value)
		}
	}
	if h != nil && h.adds {
		return values, true
	}
	last := s.typeOf(kind.Results.List[len(kind.Results.List)-1].Type)
	if !types.Identical(last, types.Universe.Lookup("error").Type()) {
		return nil, false
	}
	return values[:len(values)-1], true
}

func (s *source) zero(e ast.Expr) (string, bool) {
	t := s.typeOf(e)
	if _, ok := types.Unalias(t).(*types.TypeParam); ok {
		return "*new(" + s.text(e) + ")", true
	}
	switch u := t.Underlying().(type) {
	case *types.Basic:
		switch {
		case u.Info()&types.IsBoolean != 0:
			return "false", true
		case u.Info()&types.IsString != 0:
			return `""`, true
		case u.Info()&types.IsNumeric != 0:
			return "0", true
		}
		return "nil", true
	case *types.Struct, *types.Array:
		ok := true
		ast.Inspect(e, func(n ast.Node) bool {
			if id, isIdent := n.(*ast.Ident); isIdent {
				name, v1 := s.declaration(id)
				ok = ok && (!v1 || isKept(name))
			}
			return true
		})
		return s.text(e) + "{}", ok
	}
	return "nil", true
}
