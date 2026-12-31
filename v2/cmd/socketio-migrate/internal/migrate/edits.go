package migrate

import (
	"bytes"
	"cmp"
	"fmt"
	"go/ast"
	"go/token"
	"slices"

	"golang.org/x/tools/go/analysis"
)

// guide is the document that every diagnostic links to, with an anchor.
const guide = "https://github.com/sshaplygin/go-socket.io/blob/master/docs/MIGRATION.md"

// The categories of the diagnostics.
const (
	mechanical  = "A" // an edit that keeps the behaviour
	review      = "B" // an edit to review, or a changed behaviour
	unsupported = "C" // left to the application; the build with v2 fails there
)

// todo starts the names that are left undefined on purpose.
const todo = "TODO_socketio_migrate_"

// A finding is a diagnostic with the edits that belong to it.
type finding struct {
	rule, category, message, anchor string
	pos, end                        token.Pos
}

// The order of the insertions at one position.
const (
	closing = iota // the end of an expression that ends there
	after          // statements behind a statement
	before         // statements ahead of a statement
	opening        // the start of an expression
)

// An edit replaces the source from pos to end. The order and the size of the node concerned
// sort the insertions at one position.
type edit struct {
	pos, end token.Pos
	text     string
	order    int
	size     token.Pos
	owner    *finding
}

func (s *source) find(category, anchor string, n ast.Node, format string, args ...any) *finding {
	f := &finding{s.rule, category, fmt.Sprintf(format, args...), anchor, n.Pos(), n.End()}
	s.findings = append(s.findings, f)
	return f
}

func (s *source) replace(f *finding, pos, end token.Pos, text string) {
	s.edits = append(s.edits, &edit{pos: pos, end: end, text: text, owner: f})
}

func (s *source) insert(f *finding, pos token.Pos, order int, text string) {
	s.edits = append(s.edits, &edit{pos: pos, end: pos, text: text, order: order, owner: f})
}

// wrap puts text around n. Wrappers of one position nest as their nodes do.
func (s *source) wrap(f *finding, n ast.Node, left, right string) {
	size := n.End() - n.Pos()
	s.edits = append(s.edits,
		&edit{pos: n.Pos(), end: n.Pos(), text: left, order: opening, size: -size, owner: f},
		&edit{pos: n.End(), end: n.End(), text: right, order: closing, size: size, owner: f})
}

// remove deletes the source from pos to end, with the edits and the findings of other rules in it.
func (s *source) remove(f *finding, pos, end token.Pos) {
	s.edits = append(s.edits, &edit{pos: pos, end: end, owner: f})
	s.removed = append(s.removed, span{pos, end})
}

type span struct{ pos, end token.Pos }

// resolve drops what lies in removed source, sorts the edits and joins the insertions at one
// position into one edit, because a driver may apply the diagnostics in any order. It fails when
// edits overlap.
func (s *source) resolve() error {
	s.findings = slices.DeleteFunc(s.findings, func(f *finding) bool {
		return f.rule != "socketiooptions" && slices.ContainsFunc(s.removed, func(r span) bool { return r.pos <= f.pos && f.end <= r.end })
	})
	s.edits = slices.DeleteFunc(s.edits, func(e *edit) bool {
		return slices.ContainsFunc(s.removed, func(r span) bool {
			return r.pos <= e.pos && e.end <= r.end && (e.end-e.pos) < (r.end-r.pos) && (e.pos != e.end || e.pos != r.pos && e.pos != r.end)
		})
	})
	slices.SortStableFunc(s.edits, func(a, b *edit) int {
		return cmp.Or(cmp.Compare(a.pos, b.pos), cmp.Compare(a.end, b.end), cmp.Compare(a.order, b.order), cmp.Compare(a.size, b.size))
	})
	merged := s.edits[:0]
	for _, e := range s.edits {
		if len(merged) > 0 {
			last := merged[len(merged)-1]
			if e.pos == e.end && last.pos == last.end && e.pos == last.pos {
				last.text += e.text
				continue
			}
			if e.pos < last.end {
				return fmt.Errorf("%s: the edits of %s and %s overlap", s.pass.Fset.Position(e.pos), last.owner.rule, e.owner.rule)
			}
		}
		merged = append(merged, e)
	}
	s.edits = merged
	return nil
}

// apply returns the source of f with the edits.
func (s *source) apply(f *file) []byte {
	var out bytes.Buffer
	done := 0
	for _, e := range s.edits {
		if f.token.Base() <= int(e.pos) && int(e.pos) <= f.token.Base()+f.token.Size() {
			out.Write(f.src[done:f.token.Offset(e.pos)])
			out.WriteString(e.text)
			done = f.token.Offset(e.end)
		}
	}
	out.Write(f.src[done:])
	return out.Bytes()
}

// diagnostics returns the findings with their edits by rule, in the order of the source.
func (s *source) diagnostics() diagnostics {
	edits := map[*finding][]analysis.TextEdit{}
	for _, e := range s.edits {
		edits[e.owner] = append(edits[e.owner], analysis.TextEdit{Pos: e.pos, End: e.end, NewText: []byte(e.text)})
	}
	slices.SortStableFunc(s.findings, func(a, b *finding) int { return cmp.Compare(a.pos, b.pos) })
	result := diagnostics{}
	for _, f := range s.findings {
		link := guide + "#" + f.anchor
		d := analysis.Diagnostic{Pos: f.pos, End: f.end, Category: f.category, URL: link,
			Message: fmt.Sprintf("%s [%s, %s]", f.message, f.category, link)}
		if list := edits[f]; len(list) > 0 {
			d.SuggestedFixes = []analysis.SuggestedFix{{Message: f.message, TextEdits: list}}
		}
		result[f.rule] = append(result[f.rule], d)
	}
	return result
}
