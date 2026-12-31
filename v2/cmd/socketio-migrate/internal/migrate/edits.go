package migrate

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/token"
	"slices"
	"strings"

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
	kept                            bool // also when it lies in removed source
}

// The order of the insertions at one position.
const (
	closing = iota // the end of an expression that ends there
	suffix         // the rest of a statement or a declaration, behind its expressions
	after          // statements behind a statement
	before         // statements ahead of a statement
	prefix         // the start of a statement, ahead of its expressions
	opening        // the start of an expression
)

// An edit replaces the source from pos to end by text or, when it has parts, by these. The order
// and the size of the node concerned sort the insertions at one position.
type edit struct {
	pos, end token.Pos
	text     string
	parts    []any
	order    int
	size     token.Pos
	owner    *finding
}

// inside reports whether an edit belongs to the source from pos to end. An edit that ends at a
// border does when its node is smaller, and with whole also when it is the same.
func (e *edit) inside(pos, end token.Pos, whole bool) bool {
	if e.pos < pos || end < e.end {
		return false
	}
	if pos < e.pos && e.end < end {
		return true
	}
	size := e.end - e.pos
	if size == 0 {
		size = max(e.size, -e.size)
	}
	return size > 0 && (size < end-pos || whole && size == end-pos)
}

func (s *source) find(category, anchor string, n ast.Node, format string, args ...any) *finding {
	f := &finding{s.rule, category, fmt.Sprintf(format, args...), anchor, n.Pos(), n.End(), false}
	s.findings = append(s.findings, f)
	return f
}

func (s *source) replace(f *finding, pos, end token.Pos, text string) {
	s.edits = append(s.edits, &edit{pos: pos, end: end, text: text, owner: f})
}

// compose replaces a node by parts: a string, a *string that a later rule sets, a node, whose
// source moves there with the edits in it, or a list of parts. A node can occur more than once.
func (s *source) compose(f *finding, n ast.Node, parts ...any) {
	s.edits = append(s.edits, &edit{pos: n.Pos(), end: n.End(), parts: parts, owner: f})
}

func (s *source) insert(f *finding, pos token.Pos, order int, parts ...any) {
	s.edits = append(s.edits, &edit{pos: pos, end: pos, parts: parts, order: order, owner: f})
}

// wrap puts text around n. Wrappers of one position nest as their nodes do.
func (s *source) wrap(f *finding, n ast.Node, left, right any) {
	size := n.End() - n.Pos()
	s.edits = append(s.edits,
		&edit{pos: n.Pos(), end: n.Pos(), parts: []any{left}, order: opening, size: -size, owner: f},
		&edit{pos: n.End(), end: n.End(), parts: []any{right}, order: closing, size: size, owner: f})
}

// remove deletes the source from pos to end, with the edits and the findings of other rules in it.
func (s *source) remove(f *finding, pos, end token.Pos) {
	s.edits = append(s.edits, &edit{pos: pos, end: end, owner: f})
	s.removed = append(s.removed, span{pos, end})
	f.kept = true
}

// A span is a part of the source that is no node.
type span struct{ pos, end token.Pos }

func (s span) Pos() token.Pos { return s.pos }
func (s span) End() token.Pos { return s.end }

// resolve drops what lies in removed source, writes the text of the edits with parts, sorts the
// edits and joins the insertions at one position into one edit, because a driver may apply the
// diagnostics in any order. It fails when edits overlap.
func (s *source) resolve() error {
	s.findings = slices.DeleteFunc(s.findings, func(f *finding) bool {
		return f.rule != "socketiooptions" && !f.kept && slices.ContainsFunc(s.removed, func(r span) bool { return r.pos <= f.pos && f.end <= r.end })
	})
	s.edits = slices.DeleteFunc(s.edits, func(e *edit) bool {
		return slices.ContainsFunc(s.removed, func(r span) bool {
			return r.pos <= e.pos && e.end <= r.end && (e.end-e.pos) < (r.end-r.pos) && (e.pos != e.end || e.pos != r.pos && e.pos != r.end)
		})
	})
	list, err := s.merged(s.edits)
	s.edits = list
	return err
}

// merged returns the edits of a list that lie in no other one with parts, which holds the result
// of the ones in it, with their text and in the order of the source.
func (s *source) merged(list []*edit) ([]*edit, error) {
	var outer []*edit
	for _, e := range list {
		if slices.ContainsFunc(list, func(other *edit) bool {
			return other != e && len(other.parts) > 0 && e.inside(other.pos, other.end, false)
		}) {
			continue
		}
		copied := *e
		if e.parts != nil {
			var err error
			if copied.text, err = s.render(e.parts); err != nil {
				return nil, err
			}
			copied.parts = nil
		}
		outer = append(outer, &copied)
	}
	slices.SortStableFunc(outer, func(a, b *edit) int {
		return cmp.Or(cmp.Compare(a.pos, b.pos), cmp.Compare(a.end, b.end), cmp.Compare(a.order, b.order), cmp.Compare(a.size, b.size))
	})
	merged := outer[:0]
	for _, e := range outer {
		if len(merged) > 0 {
			last := merged[len(merged)-1]
			if e.pos == e.end && last.pos == last.end && e.pos == last.pos {
				last.text += e.text
				continue
			}
			if e.pos < last.end {
				return nil, fmt.Errorf("%s: the edits of %s and %s overlap", s.pass.Fset.Position(e.pos), last.owner.rule, e.owner.rule)
			}
		}
		merged = append(merged, e)
	}
	return merged, nil
}

// render returns the text of a part of an edit.
func (s *source) render(part any) (string, error) {
	switch part := part.(type) {
	case string:
		return part, nil
	case *string:
		return *part, nil
	case []any:
		var text strings.Builder
		for _, part := range part {
			t, err := s.render(part)
			if err != nil {
				return "", err
			}
			text.WriteString(t)
		}
		return text.String(), nil
	}
	n := part.(ast.Node)
	var list []*edit
	for _, e := range s.edits {
		if e.inside(n.Pos(), n.End(), true) {
			list = append(list, e)
		}
	}
	list, err := s.merged(list)
	return s.edited(s.fileOf(n.Pos()), n.Pos(), n.End(), list), err
}

// apply returns the source of f with the edits.
func (s *source) apply(f *file) []byte {
	var list []*edit
	for _, e := range s.edits {
		if f.token.Base() <= int(e.pos) && int(e.pos) <= f.token.Base()+f.token.Size() {
			list = append(list, e)
		}
	}
	return []byte(s.edited(f, f.token.Pos(0), f.token.Pos(f.token.Size()), list))
}

// edited returns the source from pos to end with a sorted list of edits in it.
func (s *source) edited(f *file, pos, end token.Pos, list []*edit) string {
	var out strings.Builder
	for _, e := range list {
		out.Write(f.src[f.token.Offset(pos):f.token.Offset(e.pos)])
		out.WriteString(e.text)
		pos = e.end
	}
	out.Write(f.src[f.token.Offset(pos):f.token.Offset(end)])
	return out.String()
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
