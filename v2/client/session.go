package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	engineclient "github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// engineConn is what the dialer returns.
type engineConn interface {
	engineio.Conn
	engineclient.SessionState
}

// sendFailer is a connection that tells when it sends nothing any more while it still reads: that
// of the dialer over polling, after a POST that failed.
type sendFailer interface{ SendFailed() <-chan struct{} }

type sessionState int

const (
	sessionOpen     sessionState = iota
	sessionDraining              // the client has left it: what is queued is written, and what arrives dropped
	sessionClosed                // its queue is discarded and its connection closed or being closed
)

// session is one Engine.IO session: its reader, its writer and its queue. The state moves forward
// only. Client.mu guards what changes.
type session struct {
	c     *Client
	conn  engineConn
	out   sio.Queue
	state sessionState
	limit *time.Timer // of the drain
	// recovers tells that a loss starts a reconnection: the server has acknowledged a CONNECT, or a
	// reconnection has opened the session.
	recovers bool
	// silent tells that the connection sends nothing any more, while the reader can still have
	// messages of the server. The sockets then hold what is emitted, as they do without a
	// connection, and refuse an answer to an event. It never becomes false.
	silent bool
	over   chan struct{} // closed with the session, for watch; nil when nobody watches
}

// watch makes the session silent when failed is closed, and ends with the session.
func (ses *session) watch(failed <-chan struct{}) {
	select {
	case <-failed:
		ses.silence()
	case <-ses.over:
	}
}

// silence makes the session silent. The ctx of its connections is done from then on, as after their
// end, which follows when the reader has it: what a callback emits with that ctx is not held for the
// next connection.
func (ses *session) silence() {
	c := ses.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if ses.silent || c.ses != ses {
		return
	}
	ses.silent = true
	for s := c.base; s != nil; s = s.after {
		if s.conn != nil {
			c.ends++
			s.conn.cancel()
		}
	}
}

// drain lets the writer close an open session once farewells and what is queued before them are
// written, and closes it at the end of the bound. mu is held.
func (ses *session) drain(farewells []sio.Group) {
	if ses.state != sessionOpen {
		return
	}
	ses.state = sessionDraining
	ses.out.Seal()
	ses.out.Settle(0, 0, farewells...)
	if ses.out.Finish() {
		ses.close()
		return
	}
	bound := ses.conn.PingTimeout()
	if t := ses.c.options.closeTimeout; t > 0 {
		bound = min(bound, t)
	}
	ses.limit = time.AfterFunc(bound, ses.finish)
}

// finish is close without the lock.
func (ses *session) finish() {
	ses.c.mu.Lock()
	defer ses.c.mu.Unlock()
	ses.close()
}

// close discards the queue and closes the connection, once, on a goroutine of its own, because
// Close waits for the network. mu is held.
func (ses *session) close() {
	if ses.state == sessionClosed {
		return
	}
	ses.state = sessionClosed
	ses.out.Close()
	if ses.limit != nil {
		ses.limit.Stop()
	}
	if ses.over != nil {
		close(ses.over)
	}
	go hangUp(ses.conn)
}

// lost ends the session, also a draining one, because its connection has ended, and reports
// whether it was open.
func (ses *session) lost(reason string) (open bool) {
	ses.c.mu.Lock()
	defer ses.c.mu.Unlock()
	return ses.c.lose(ses, reason)
}

// fail ends an open session because of err, which concerns the namespace nsp ("" for none), and
// logs err. What the server sends during a drain does not end it.
func (ses *session) fail(reason, nsp string, err error) {
	ses.c.mu.Lock()
	open := ses.state == sessionOpen
	if open {
		ses.c.lose(ses, reason)
	}
	ses.c.mu.Unlock()
	if open {
		ses.unhandled(nsp, err)
	}
}

// unhandled logs err, which has ended the session: nobody else tells the application the cause.
func (ses *session) unhandled(nsp string, err error) {
	args := []any{"sid", ses.conn.ID()}
	if nsp != "" {
		args = append(args, "nsp", nsp)
	}
	ses.c.log.Log(context.Background(), slog.LevelWarn, "socketio: unhandled error", append(args, "err", err)...)
}

// run runs loop, which is read or write. A log handler can end the goroutine there with
// runtime.Goexit. Nobody else reads or writes, so the session then ends.
func (ses *session) run(loop func()) {
	returned := false
	defer func() {
		if returned {
			return
		}
		// A panic of the application ends the process. Nothing else is done first.
		if cause := recover(); cause != nil {
			panic(cause)
		}
		if ses.lost(socketio.DisconnectReasonTransportError) {
			ses.unhandled("", errSessionExited)
		}
	}()
	loop()
	returned = true
}

// read is the only reader of the connection. It runs until the connection ends, also while the
// session drains, because the heartbeat needs it. It waits for no writer, callback or handler.
func (ses *session) read() {
	assembler, err := parser.NewAssembler(ses.c.options.limits)
	if err != nil { // resolve sets no such limit
		ses.fail(socketio.DisconnectReasonParseError, "", err)
		return
	}
	var expiry *time.Timer // of the binary message being assembled
	defer func() {
		if expiry != nil {
			expiry.Stop()
		}
	}()
	for {
		ft, data, err := ses.next()
		if err != nil {
			reason := ses.conn.CloseReason()
			if reason == "" { // only the reader of the message has failed
				reason = socketio.DisconnectReasonTransportError
			}
			ses.lost(reason)
			return
		}
		var p parser.Packet
		var complete bool
		if ft == frame.Binary {
			p, complete, err = assembler.Binary(data)
		} else {
			p, complete, err = assembler.Text(data)
		}
		deadline, pending := assembler.Deadline()
		if !pending && expiry != nil {
			expiry.Stop()
			expiry = nil
		} else if pending && expiry == nil {
			expiry = time.AfterFunc(time.Until(deadline), func() {
				ses.fail(socketio.DisconnectReasonParseError, "", parser.ErrAttachmentTimeout)
			})
		}
		if complete {
			err = ses.handle(p)
		}
		switch {
		case err == nil:
		case errors.Is(err, errHandlerQueueFull):
			ses.fail(socketio.DisconnectReasonHandlerQueueFull, p.Namespace, err)
		default: // the next read then fails, unless the session drains
			ses.fail(socketio.DisconnectReasonParseError, p.Namespace, err)
		}
	}
}

// next returns the next message, cut one byte above the limit, which is enough for the parser to
// reject it.
func (ses *session) next() (frame.Type, []byte, error) {
	ft, r, err := ses.conn.NextReader()
	if err != nil {
		return 0, nil, err
	}
	limit := int64(ses.c.options.limits.MaxEventBytes)
	if limit < math.MaxInt64 {
		limit++
	}
	data, err := io.ReadAll(io.LimitReader(r, limit))
	return ft, data, errors.Join(err, r.Close())
}

// handle gives p to the socket of its namespace. An error ends the session.
func (ses *session) handle(p parser.Packet) error {
	var id socketio.SocketID
	var offsets bool
	var refusal *socketio.ConnectError
	switch p.Type {
	case parser.Connect:
		id, offsets = acknowledged(p.Data)
	case parser.ConnectError:
		refusal = rejection(p.Data)
	}
	taken, err := ses.receive(p, id, offsets, refusal)
	switch {
	case errors.Is(err, errDisconnected): // no call of Connect has to be there
		ses.unhandled(p.Namespace, err)
		return nil
	case err == nil && !taken:
		ses.c.log.Log(context.Background(), slog.LevelDebug, "socketio: packet dropped",
			"sid", ses.conn.ID(), "nsp", p.Namespace, "type", p.Type.String())
	}
	return err
}

// receive does what the state of the namespace of p demands (docs/ROADMAP.md, 2.3 v1 continuity,
// Packets by state, and 2.3F, End during a CONNECT). It reports whether p had a receiver, and
// errDisconnected for a DISCONNECT in place of the ack of a reconnection. A session that the client
// has left drops everything, without a record.
func (ses *session) receive(p parser.Packet, id socketio.SocketID, offsets bool, refusal *socketio.ConnectError) (taken bool, err error) {
	c := ses.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if ses.state != sessionOpen {
		return true, nil
	}
	s := c.sockets[p.Namespace]
	if s == nil {
		return false, nil
	}
	pending := s.state == pending
	if s.unanswered && !pending { // the socket has given up the CONNECT
		switch p.Type {
		case parser.Connect, parser.ConnectError, parser.Disconnect:
			s.answered(p.Type == parser.Connect)
		}
		return p.Type == parser.Connect, nil
	}
	if s.conn == nil {
		return false, nil
	}
	switch p.Type {
	case parser.Connect:
		if !pending {
			return false, nil
		}
		if id == "" {
			return true, errNoSocketID
		}
		if offsets {
			s.conn.ctx = sio.WithOffsets(s.conn.ctx) // no callback has it before accepted
		}
		s.accepted(id)
	case parser.ConnectError:
		if !pending {
			return false, nil
		}
		s.refused(refusal)
	case parser.Disconnect:
		if pending && (s.attempt == nil || !s.attempt.first) {
			err = errDisconnected
		}
		s.unanswered = false
		s.quit(errDisconnected, socketio.DisconnectReasonServerDisconnect, false)
		return true, err
	case parser.Event:
		return true, s.arrived(p)
	case parser.Ack:
		return s.complete(p), nil
	}
	return true, nil
}

// acknowledged returns the sid in the payload of a CONNECT ack, or "", and whether it has a string pid:
// the server then has connection state recovery and appends an offset to the events that it stores.
func acknowledged(data []byte) (id socketio.SocketID, offsets bool) {
	var ack struct {
		SID socketio.SocketID `json:"sid"`
		PID json.RawMessage   `json:"pid"`
	}
	_ = json.Unmarshal(data, &ack) // no sid then
	return ack.SID, len(ack.PID) > 0 && ack.PID[0] == '"'
}

// rejection returns the error in the payload of a CONNECT_ERROR: an object with a message and
// data, or a string.
func rejection(data []byte) *socketio.ConnectError {
	var e struct {
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if json.Unmarshal(data, &e) != nil {
		_ = json.Unmarshal(data, &e.Message) // else the message is no string
	}
	return &socketio.ConnectError{Message: e.Message, Data: e.Data}
}

// write is the only writer of the connection. It closes a draining session once the queue is
// written. A write that fails leaves the end of the session to the reader, which can still have
// messages of the server, a DISCONNECT among them, but not for longer than options.lossTimeout.
// The session is silent meanwhile, so only what was queued before is dropped here.
func (ses *session) write() {
	for ses.out.Wait() {
		groups := ses.out.Take()
		err := ses.send(groups)
		ses.out.Done(groups, err == nil)
		if err == nil {
			continue
		}
		if reason := ses.conn.CloseReason(); reason != "" {
			ses.silence()
			bound := time.AfterFunc(ses.c.options.lossTimeout, func() { ses.lost(reason) })
			for ses.out.Wait() { // until the end, so that the queue does not fill
				ses.out.Done(ses.out.Take(), false)
			}
			bound.Stop()
			break
		}
		// The server may have a part of the group, so the session cannot go on.
		ses.fail(socketio.DisconnectReasonTransportError, "", errRefused)
		ses.finish() // a session that drained
		return
	}
	ses.finish() // no effect when the queue was closed: the session is
}

func (ses *session) send(groups []sio.Group) error {
	for _, g := range groups {
		for _, m := range g.Messages() {
			if err := ses.writeMessage(m); err != nil {
				return err
			}
		}
	}
	return nil
}

func (ses *session) writeMessage(m payload.Packet) error {
	w, err := ses.conn.NextWriter(m.Frame)
	if err != nil {
		return err
	}
	if _, err = w.Write(m.Data); err != nil {
		_ = w.Close() // returns the same error
		return err
	}
	return w.Close()
}
