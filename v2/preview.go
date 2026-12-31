package socketio

import (
	"bytes"
	"context"
	"sync"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// previews decides which payload the hooks and records of the engine can show
// (Options.PreviewExclude). An attachment is a packet of its own without a namespace, so it goes
// with the last envelope of its session and direction. That one bit is all that is kept, from the
// SessionOpen hook to the SessionClose hook.
type previews struct {
	exclude  map[string]struct{}      // names of namespaces
	redactor engineio.PayloadRedactor // of the application, or nil
	sessions sync.Map                 // *previewState by session ID
}

// previewState tells for a session whether the last envelope could be shown. The engine calls
// the redactor for one packet of a direction at a time, so the fields need no lock.
type previewState struct{ in, out bool }

func newPreviews(exclude []string, redactor engineio.PayloadRedactor) *previews {
	p := &previews{exclude: make(map[string]struct{}, len(exclude)), redactor: redactor}
	for _, name := range exclude {
		p.exclude[name] = struct{}{}
	}
	return p
}

// hooks returns the hooks that bound the state to the open sessions.
func (p *previews) hooks() *engineio.Hooks {
	return &engineio.Hooks{
		SessionOpen: func(ctx context.Context, s engineio.SessionInfo) context.Context {
			p.sessions.Store(s.SID, new(previewState))
			return ctx
		},
		SessionClose: func(_ context.Context, s engineio.SessionInfo, _ engineio.CloseReason, _ error, _ time.Duration) {
			p.sessions.Delete(s.SID)
		},
	}
}

// redact is the engineio.PayloadRedactor. That of the application gets every packet, as package
// engineio promises, but cannot show what this layer hides.
func (p *previews) redact(m engineio.PacketPayload) []byte {
	shown := m.Type != packet.MESSAGE || p.shows(m)
	payload := m.Payload
	if p.redactor != nil {
		payload = p.redactor(m)
	}
	if !shown {
		return nil
	}
	return payload
}

// shows reports whether the MESSAGE packet m can be shown. An attachment without an envelope, and
// one of a session whose SessionClose has been called, cannot.
func (p *previews) shows(m engineio.PacketPayload) bool {
	last := new(bool)
	if s, ok := p.sessions.Load(m.SID); ok { // else a late packet, for which nothing may be kept
		if last = &s.(*previewState).in; m.Direction == engineio.DirectionOut {
			last = &s.(*previewState).out
		}
	}
	if m.Frame != frame.Binary {
		*last = p.showsEnvelope(m.Payload, m.Direction)
	}
	return *last
}

// showsEnvelope reports whether text, an envelope, can be shown: not when its namespace is
// excluded, nor when it is the CONNECT of a client and has more than the namespace. It reads the
// header as the parser does, without a check of the rest, and hides an envelope whose namespace
// cannot be told, also the CONNECT 0/name without a comma, which the parser takes: what follows
// a forgotten comma can be credentials. The answer to such a CONNECT repeats it as the name, so a
// name with a brace is hidden too.
func (p *previews) showsEnvelope(text []byte, dir engineio.Direction) bool {
	if len(text) == 0 || text[0] < '0' || text[0] > '6' {
		return false
	}
	kind, rest := text[0], text[1:]
	if kind >= '5' { // the number of attachments
		n := 0
		for n < len(rest) && rest[n] >= '0' && rest[n] <= '9' {
			n++
		}
		if n == 0 || n == len(rest) || rest[n] != '-' {
			return false
		}
		rest = rest[n+1:]
	}
	name := []byte("/")
	if len(rest) > 0 && rest[0] == '/' {
		end := bytes.IndexByte(rest, ',')
		if end < 0 {
			return false
		}
		name, rest = rest[:end], rest[end+1:]
		if bytes.IndexByte(name, '{') >= 0 {
			return false
		}
	}
	if kind == '0' && dir == engineio.DirectionIn && len(rest) > 0 {
		return false // credentials
	}
	_, excluded := p.exclude[string(name)]
	return !excluded
}
