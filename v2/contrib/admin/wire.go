package admin

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// The forms of docs/ADMIN_UI.md, Wire contract, that development mode sends.

// socketRecord is the Socket of the wire contract. None of its members is nil.
type socketRecord struct {
	ID        socketio.SocketID `json:"id"`
	ClientID  string            `json:"clientId"`
	Transport string            `json:"transport"`
	Namespace string            `json:"nsp"`
	Data      json.RawMessage   `json:"data"`
	Handshake handshakeRecord   `json:"handshake"`
	Rooms     []socketio.Room   `json:"rooms"`
}

type handshakeRecord struct {
	Address string                     `json:"address"`
	Headers map[string]json.RawMessage `json:"headers"`
	Query   map[string]json.RawMessage `json:"query"`
	Issued  int64                      `json:"issued"`
	Secure  bool                       `json:"secure"`
	Time    string                     `json:"time"`
	URL     string                     `json:"url"`
	XDomain bool                       `json:"xdomain"`
}

var emptyObject = json.RawMessage("{}")

// socket returns the record of a socket. info is that of the observation or the snapshot, s
// comes from its Socket.Snapshot, and transport is that of its session.
func (r redactor) socket(info socketio.SocketInfo, s socketio.RemoteSocket, transport string) socketRecord {
	rooms := s.Rooms
	if rooms == nil {
		rooms = []socketio.Room{}
	}
	return socketRecord{
		ID: s.ID, ClientID: clientID(info.SID), Transport: transport, Namespace: info.Namespace,
		Data: r.socketData(info.Namespace, s.Data), Handshake: r.handshake(s.Handshake), Rooms: rooms,
	}
}

// socketData returns the data of a socket in the form of the member data. Data that no message
// can hold is {}, so that one socket cannot spoil the list of all.
func (r redactor) socketData(namespace string, data json.RawMessage) json.RawMessage {
	if len(data) == 0 {
		return emptyObject
	}
	if r.data != nil {
		data = r.data(namespace, data)
	}
	if !r.nests(3, data) { // of all_sockets: ["all_sockets", [{"data": …}]]
		return emptyObject
	}
	return data
}

// handshake returns the record of RemoteSocket.Handshake.
func (r redactor) handshake(raw json.RawMessage) handshakeRecord {
	var h handshakeRecord
	if json.Unmarshal(raw, &h) != nil {
		h = handshakeRecord{} // of a producer that broke the contract of RemoteSocket
	}
	h.Headers, h.Query, h.URL = r.values(h.Headers), r.values(h.Query), r.url(h.URL)
	// A client can write both headers: the address is for display.
	for _, name := range []string{"cf-connecting-ip", "x-forwarded-for"} {
		var address string
		if json.Unmarshal(h.Headers[name], &address) == nil && address != "" {
			h.Address = address
			break
		}
	}
	return h
}

// clientID returns the key of an Engine.IO session in the UI. The session ID itself is a
// credential: whoever has it can send as the client.
func clientID(sid string) string {
	sum := sha256.Sum256([]byte(sid))
	return base64.RawURLEncoding.EncodeToString(sum[:])[:12]
}

// encode returns the record as JSON.
func (s socketRecord) encode() json.RawMessage {
	b, _ := json.Marshal(s) // each member has an encoding
	return b
}

// fit returns the record as JSON of at most limit bytes, reduced when it is larger. It returns
// false when the reduced one is larger still, except for the own socket of the client that
// receives the record.
func (s socketRecord) fit(limit int, own bool) (json.RawMessage, bool) {
	record := s.encode()
	if len(record) > limit {
		record = s.reduce(limit, own).encode()
	}
	return record, own || len(record) <= limit
}

// reduce returns the record as it is when its JSON has at most limit bytes, else without the
// members that a client or the application can make large. own marks the socket of the client that
// receives the record: its data is that of the module and stays, and the record loses its rooms at
// the last.
func (s socketRecord) reduce(limit int, own bool) socketRecord {
	if len(s.encode()) <= limit {
		return s
	}
	s.Handshake.Headers, s.Handshake.Query = map[string]json.RawMessage{}, map[string]json.RawMessage{}
	s.Handshake.URL = ""
	if !own {
		s.Data = emptyObject
	}
	if own && len(s.encode()) > limit {
		s.Rooms, s.Handshake.Address = []socketio.Room{socketio.Room(s.ID)}, "" // a header can be the address
	}
	return s
}

// eventCopy is what a queue holds of an observed EVENT.
type eventCopy struct {
	packet  parser.Packet
	name    json.RawMessage // of an event without packet, whose arguments are omitted
	omitted int             // their size in bytes, or 0
}

// maxOmittedName bounds the name of an event whose arguments are omitted, in bytes.
const maxOmittedName = 256

// copyEvent copies p, which is borrowed, unless its arguments with the event name and the
// attachments have more than limit bytes. It is called by the observer: it runs no function of
// the application, and reads a large event up to its name only.
func copyEvent(p parser.Packet, limit int) eventCopy {
	if n := payloadSize(p.Attachments, p.Data); n > limit {
		return eventCopy{name: eventName(p.Data, maxOmittedName), omitted: n}
	}
	c := eventCopy{packet: parser.Packet{Type: parser.Event, Data: bytes.Clone(p.Data)}}
	for _, b := range p.Attachments {
		c.packet.Attachments = append(c.packet.Attachments, bytes.Clone(b))
	}
	return c
}

// size returns the number of bytes that c holds, as the bound of a queue counts them.
func (c eventCopy) size() int { return payloadSize(c.packet.Attachments, c.packet.Data, c.name) }

func payloadSize(attachments [][]byte, values ...json.RawMessage) (n int) {
	for _, v := range values {
		n += len(v)
	}
	for _, b := range attachments {
		n += len(b)
	}
	return n
}

// eventName returns the first element of the arguments of an EVENT, a string or a number, as a
// string of at most limit bytes when it is longer.
func eventName(data json.RawMessage, limit int) json.RawMessage {
	dec := json.NewDecoder(bytes.NewReader(data))
	var name json.RawMessage
	if _, err := dec.Token(); err != nil || dec.Decode(&name) != nil {
		return json.RawMessage(`""`)
	}
	if len(name) <= limit {
		return name
	}
	var text string
	if json.Unmarshal(name, &text) != nil {
		text = string(name)
	}
	return quote(clip(text, limit))
}

// event returns the arguments of event_received and event_sent: the namespace, the ID of the
// socket, the arguments of c and its time. The attachments are those that the arguments refer to,
// numbered from 0.
func (r redactor) event(info socketio.SocketInfo, c eventCopy, at time.Time) parser.Arguments {
	args, attachments := r.eventArguments(info.Namespace, c)
	return parser.Arguments{
		Values:      []json.RawMessage{quote(info.Namespace), quote(info.SocketID), args, quote(timeText(at))},
		Attachments: attachments,
	}
}

func (r redactor) eventArguments(namespace string, c eventCopy) (json.RawMessage, [][]byte) {
	if c.omitted > 0 {
		return omittedArguments(c.name, c.omitted), nil
	}
	name, args, err := parser.EventArguments(c.packet) // args is owned: the application can write to it
	first := eventName(c.packet.Data, len(c.packet.Data))
	if err == nil && r.arguments != nil {
		args = r.arguments(namespace, name, args)
	}
	size := payloadSize(args.Attachments, args.Values...) + len(first)
	if err != nil || size > r.maxPayload {
		return omittedArguments(first, size), nil
	}
	limits := r.limits
	limits.MaxDepth -= 2 // ["event_sent", nsp, id, [name, …], time]
	if args.Validate(limits) != nil {
		return omittedArguments(first, size), nil
	}
	args, err = args.Slice(0, len(args.Values)) // drops and renumbers attachments
	if err != nil {
		return omittedArguments(first, size), nil
	}
	list := append(json.RawMessage{'['}, first...)
	for _, v := range args.Values {
		list = append(append(list, ','), v...)
	}
	return append(list, ']'), args.Attachments
}

// omittedArguments is the form of arguments that are too large or that the admin event cannot
// hold.
func omittedArguments(name json.RawMessage, size int) json.RawMessage {
	if len(name) > maxOmittedName {
		name = eventName(append(append(json.RawMessage{'['}, name...), ']'), maxOmittedName)
	}
	return fmt.Appendf(nil, `[%s,"[omitted: %d bytes]"]`, name, size)
}

// quote returns text as a JSON string.
func quote(text string) json.RawMessage {
	b, _ := json.Marshal(text) // a string has an encoding
	return b
}

// timeText returns t as Date.prototype.toJSON of JavaScript writes it.
func timeText(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }
