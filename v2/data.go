package socketio

import (
	"encoding/json"
	"sync/atomic"
)

// storedData is one value of SetData. The next call replaces it as a whole.
type storedData struct {
	value  any
	failed atomic.Bool // the error of its encoding is logged
}

// SetData stores v as the data of the socket, in place of the value stored before. Data
// returns it, and the RemoteSocket of the socket has it as JSON. It can be called at any
// time, also in a middleware and in OnDisconnect, and does nothing for a nil or zero Socket.
//
// Nothing is copied or encoded here. Every RemoteSocket that is made of the socket encodes the
// value anew with encoding/json, on the goroutine that asks for it. With the in-memory adapter
// each Namespace.RoomLen, Namespace.Sockets and Adapter.FetchSockets does that for every socket
// it selects and so calls the MarshalJSON method of each value, which can use the socket and
// delays only that call when it blocks. A value that the application changes after SetData,
// such as one behind a pointer, therefore has to be safe for a concurrent encoding, for example
// with a MarshalJSON of its own that takes its lock. A value without an encoding gives a
// RemoteSocket without Data and one "socketio: unhandled error" record.
func SetData[T any](s *Socket, v T) {
	if s == nil || s.ses == nil {
		return
	}
	s.setData(&storedData{value: v})
}

// Data returns the value of the last SetData when it is a T, which can be an interface that
// the value implements. It returns false when it is not, or when there is none.
func Data[T any](s *Socket) (T, bool) {
	var none T
	if s == nil {
		return none, false
	}
	s.mu.Lock()
	d := s.data
	s.mu.Unlock()
	if d == nil {
		return none, false
	}
	v, ok := d.value.(T)
	return v, ok
}

// setData is the only function that changes the data of a socket.
func (s *Socket) setData(d *storedData) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.nsp.srv.changes
	c.boundary.RLock()
	defer c.boundary.RUnlock()
	s.data = d
	if s.acked && !s.ended {
		s.changed(Observation{Kind: ObserveDataUpdated})
	}
}

// remoteData returns RemoteSocket.Data for d, the data of the socket or nil. It runs code of
// the application, so the caller holds no lock.
func (s *Socket) remoteData(d *storedData) json.RawMessage {
	if d == nil {
		return nil
	}
	data, err := json.Marshal(d.value)
	if err == nil {
		return data
	}
	if d.failed.CompareAndSwap(false, true) {
		// OnError (S2) does not get this error, so the record is always a WARN.
		s.nsp.srv.log.WarnContext(s.ses.ctx, "socketio: unhandled error",
			"sid", s.ses.conn.ID(), "nsp", clip(s.nsp.name, loggedName), "err", err)
	}
	return nil
}
