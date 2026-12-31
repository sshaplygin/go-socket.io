package migrate

import (
	"go/ast"
	"go/token"
	"strings"
)

const (
	serveAnchor = "serve"
	closeAnchor = "close"
)

// rewriteServe removes the calls of Serve, which v2 does not need, and turns Close into a
// Shutdown with the time limit of v1.
func rewriteServe(s *source) {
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
		case "socketio.Server.Serve":
			s.claim(id)
			s.rewriteServeCall(call, sel)
		case "socketio.Server.Close":
			s.claim(id)
			f := s.find(review, closeAnchor, call, "Close becomes Shutdown, which has the 10 seconds of v1 for OnDisconnect and also sends in them the messages that Close dropped")
			context, time := s.packageName(call.Pos(), "context", "context"), s.packageName(call.Pos(), "time", "time")
			ctx, cancel := unused("ctx", sel.X), unused("cancel", sel.X)
			s.compose(f, call, "func() error {\n"+ctx+", "+cancel+" := "+context+".WithTimeout("+context+".Background(), 10*"+time+".Second)\ndefer "+cancel+"()\nreturn ",
				sel.X, ".Shutdown("+ctx+")\n}()")
		}
	})
}

func (s *source) rewriteServeCall(call *ast.CallExpr, sel *ast.SelectorExpr) {
	if stmt := s.discarded(call); stmt != nil {
		const message = "v2 has no Serve: the server runs from NewServer on"
		if !s.droppable(sel.X) {
			s.compose(s.find(mechanical, serveAnchor, call, message), stmt, "_ = ", sel.X)
			return
		}
		f := s.find(mechanical, serveAnchor, call, message)
		pos, end := s.wholeLine(stmt.Pos(), s.lineEnd(stmt.End()))
		s.remove(f, pos, end)
		return
	}
	f := s.find(review, serveAnchor, call, "v2 has no Serve: the result arrives when the context ends, not when the server is closed")
	ctx := s.contextParameter(call)
	if ctx == "" {
		f.message += ". Remove the wait for it"
		s.compose(f, call, todo+"serve()")
		return
	}
	s.compose(f, call, "func() error { <-"+ctx+".Done(); return nil }()")
}

// discarded returns the statement to remove when nothing uses the result of Serve: the call, an
// assignment of it to the blank identifier, a go statement with it, or one with a function literal that does no more.
func (s *source) discarded(call *ast.CallExpr) ast.Stmt {
	var stmt ast.Stmt
	switch parent := s.parents[call].(type) {
	case *ast.ExprStmt, *ast.GoStmt:
		stmt = parent.(ast.Stmt)
	case *ast.AssignStmt:
		if id, ok := parent.Lhs[0].(*ast.Ident); len(parent.Lhs) == 1 && ok && id.Name == "_" {
			stmt = parent
		}
	}
	if stmt == nil || s.listOf(stmt) == nil {
		return nil
	}
	if body, ok := s.parents[stmt].(*ast.BlockStmt); ok && len(body.List) == 1 {
		if lit, ok := s.parents[body].(*ast.FuncLit); ok && len(lit.Type.Params.List) == 0 {
			if start, ok := s.parents[s.parents[lit]].(*ast.GoStmt); ok && start.Call.Fun == ast.Expr(lit) && s.listOf(start) != nil {
				return start
			}
		}
	}
	return stmt
}

// wholeLine extends the source from pos to end by the indentation and the line end around it when
// nothing else is on its lines.
func (s *source) wholeLine(pos, end token.Pos) (token.Pos, token.Pos) {
	in := s.fileOf(pos)
	lead := string(in.src[:in.token.Offset(pos)])
	line := strings.TrimRight(lead, " \t")
	if strings.HasSuffix(line, "\n") && strings.HasPrefix(string(in.src[in.token.Offset(end):]), "\n") {
		return pos - token.Pos(len(lead)-len(line)), end + 1
	}
	return pos, end
}
