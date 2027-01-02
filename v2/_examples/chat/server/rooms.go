package server

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	socketio "github.com/sshaplygin/go-socket.io/v2"

	"github.com/sshaplygin/go-socket.io/v2/_examples/chat/event"
)

// maxRooms bounds the rooms with their histories. A room that nobody is in gives its place to a new one.
const maxRooms = 500

// roomPrefix separates the rooms of the chat from the room that each socket has under its ID. Without it
// a client could join the room of another one, which would then get no direct message: direct takes a room
// with two sockets for no user.
const roomPrefix = "room:"

func socketRoom(name string) socketio.Room { return socketio.Room(roomPrefix + name) }

// chatRooms returns the names of the rooms of the chat among the rooms of a socket.
func chatRooms(all []socketio.Room) []string {
	var names []string
	for _, room := range all {
		if name, ok := strings.CutPrefix(string(room), roomPrefix); ok {
			names = append(names, name)
		}
	}
	return names
}

// rooms is the state of the namespace. It belongs to this process.
type rooms struct {
	nsp *socketio.Namespace

	mu     sync.Mutex
	byName map[string]*room
}

type room struct {
	users int // the sockets that are in the room or that join it, guarded by rooms.mu

	// mu is held while an event of the room is queued for the members, which waits for none of them, so
	// that all get the events in the same order, and a new member gets its history in between. It is
	// taken before rooms.mu.
	mu      sync.Mutex
	members map[socketio.SocketID]event.User
	history []event.Delivery
}

// Register creates the namespace /chat with its handlers.
func Register(ctx context.Context, srv *socketio.Server) error {
	_, err := register(ctx, srv)
	return err
}

func register(ctx context.Context, srv *socketio.Server) (*rooms, error) {
	n, err := srv.Namespace(ctx, event.Namespace)
	if err != nil {
		return nil, err
	}
	r := &rooms{nsp: n, byName: map[string]*room{}}
	return r, errors.Join(
		n.Use(socketio.Auth(authenticate)),
		event.Join.Handle(n, r.join),
		event.Leave.Handle(n, r.leave),
		event.Message.Handle(n, r.message),
		event.Direct.Handle(n, r.direct),
		event.SetTyping.Handle(n, r.typing),
		n.OnError(func(ctx context.Context, s *socketio.Socket, err error) {
			if !errors.As(err, new(*socketio.AckError)) { // the client knows why it was refused
				n.Logger().WarnContext(ctx, "chat: event failed", "socket", s.ID(), "err", err)
			}
		}),
		n.OnDisconnect(func(ctx context.Context, s *socketio.Socket, _ string) {
			for _, name := range chatRooms(s.LastRooms()) {
				r.quit(ctx, s, name)
			}
		}),
	)
}

func invalid(message string) error {
	return &socketio.AckError{Code: event.CodeInvalid, Message: message}
}

func notMember(room string) error {
	return &socketio.AckError{Code: event.CodeNotMember, Message: "you are not in the room " + room}
}

// named reports whether s is no blank text and has at most limit characters.
func named(s string, limit int) bool {
	return strings.TrimSpace(s) != "" && utf8.RuneCountInString(s) <= limit
}

func authenticate(_ context.Context, s *socketio.Socket, c event.Credentials) error {
	if !named(c.Nickname, event.MaxNickname) {
		return &socketio.ConnectError{
			Message: "a nickname of 1 to 32 characters is required",
			Data:    json.RawMessage(`{"code":"` + event.CodeInvalid + `"}`),
		}
	}
	socketio.SetData(s, event.User{ID: s.ID(), Nickname: c.Nickname})
	return nil
}

// enter returns the room called name for a socket that joins it, which release undoes.
func (r *rooms) enter(name string) (*room, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rm := r.byName[name]
	if rm == nil {
		if len(r.byName) >= maxRooms {
			for old, empty := range r.byName {
				if empty.users == 0 {
					delete(r.byName, old)
					break
				}
			}
		}
		if len(r.byName) >= maxRooms {
			return nil, &socketio.AckError{Code: event.CodeTooManyRooms, Message: "the server has no place for another room"}
		}
		rm = &room{members: map[socketio.SocketID]event.User{}}
		r.byName[name] = rm
	}
	rm.users++
	return rm, nil
}

func (r *rooms) release(rm *room) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rm.users--
}

// lock returns the room called name with its lock held, and the user that s is in it, or false.
func (r *rooms) lock(s *socketio.Socket, name string) (*room, event.User, bool) {
	r.mu.Lock()
	rm := r.byName[name]
	r.mu.Unlock()
	if rm == nil {
		return nil, event.User{}, false
	}
	rm.mu.Lock()
	user, ok := rm.members[s.ID()]
	if !ok {
		rm.mu.Unlock()
	}
	return rm, user, ok
}

// emit sends an event to all whom b selects. The context of a handler ends when its client leaves, and
// the others get the event all the same. A recipient that has left, or that reads too slowly and is
// disconnected for that, is no failure of the sender.
func emit[T any](ctx context.Context, b socketio.BroadcastOperator, e socketio.Event[T], v T) (socketio.BroadcastResult, error) {
	result, err := e.EmitTo(context.WithoutCancel(ctx), b, v)
	if errors.Is(err, socketio.ErrSocketClosed) || errors.Is(err, socketio.ErrWriteBufferFull) {
		err = nil
	}
	return result, err
}

func (r *rooms) join(ctx context.Context, s *socketio.Socket, name string) (struct{}, error) {
	none := struct{}{}
	if !named(name, event.MaxRoomName) {
		return none, invalid("a room has a name of 1 to 64 characters")
	}
	// The events of a socket come one after another, so no other Join of it runs. The bound keeps one client
	// from taking the places of all rooms; one with many connections can still do that.
	if in := chatRooms(s.Rooms()); len(in) >= event.MaxRooms && !slices.Contains(in, name) {
		return none, &socketio.AckError{Code: event.CodeTooManyRooms, Message: "you are in too many rooms: leave one first"}
	}
	rm, err := r.enter(name)
	if err != nil {
		return none, err
	}
	rm.mu.Lock()
	defer rm.mu.Unlock()
	if _, member := rm.members[s.ID()]; member {
		r.release(rm)
		return none, nil
	}
	if len(rm.members) >= event.MaxMembers {
		r.release(rm)
		return none, &socketio.AckError{Code: event.CodeRoomFull, Message: "the room " + name + " is full"}
	}
	if err := s.Join(socketRoom(name)); err != nil { // s has left meanwhile
		r.release(rm)
		return none, err
	}
	// From here on OnDisconnect finds the room in LastRooms.
	user, _ := socketio.Data[event.User](s)
	rm.members[s.ID()] = user
	if _, err := emit(ctx, s.To(socketRoom(name)), event.Presence, event.RoomPresence{Room: name, User: user, Online: true}); err != nil {
		return none, err
	}
	members := make([]event.User, 0, len(rm.members))
	for _, member := range rm.members {
		members = append(members, member)
	}
	slices.SortFunc(members, func(a, b event.User) int {
		return cmp.Or(cmp.Compare(a.Nickname, b.Nickname), cmp.Compare(a.ID, b.ID))
	})
	messages := rm.history
	if messages == nil {
		messages = []event.Delivery{} // [] in JSON, not null
	}
	return none, event.History.Emit(ctx, s, event.RoomHistory{Room: name, Members: members, Messages: messages})
}

func (r *rooms) leave(ctx context.Context, s *socketio.Socket, name string) (struct{}, error) {
	if !r.quit(ctx, s, name) {
		return struct{}{}, notMember(name)
	}
	return struct{}{}, nil
}

// quit takes s out of the room called name and tells the others. It returns false when s is not in it.
func (r *rooms) quit(ctx context.Context, s *socketio.Socket, name string) bool {
	rm, user, ok := r.lock(s, name)
	if !ok {
		return false
	}
	defer rm.mu.Unlock()
	delete(rm.members, s.ID())
	r.release(rm)
	_ = s.Leave(socketRoom(name)) // a socket that has ended has left it
	_, _ = emit(ctx, s.To(socketRoom(name)), event.Presence, event.RoomPresence{Room: name, User: user})
	return true
}

func (r *rooms) message(ctx context.Context, s *socketio.Socket, p event.Post) (event.Receipt, error) {
	d, err := delivery(p.Text, p.Image)
	if err != nil {
		return event.Receipt{}, err
	}
	rm, user, ok := r.lock(s, p.Room)
	if !ok {
		return event.Receipt{}, notMember(p.Room)
	}
	defer rm.mu.Unlock()
	d.Room, d.From, d.Time = p.Room, user, time.Now().UTC()
	if _, err := emit(ctx, s.To(socketRoom(p.Room)), event.Delivered, d); err != nil {
		return event.Receipt{}, err
	}
	if d.Image != nil { // the bytes would not fit in the event History
		d.Image = &event.Image{Name: d.Image.Name, Type: d.Image.Type, Size: d.Image.Size}
	}
	rm.history = append(rm.history, d)
	if len(rm.history) > event.MaxHistory {
		rm.history = slices.Delete(rm.history, 0, 1)
	}
	return event.Receipt{ID: d.ID, Time: d.Time}, nil
}

// direct sends a message to the room that each socket has under its ID.
func (r *rooms) direct(ctx context.Context, s *socketio.Socket, p event.DirectPost) (event.Receipt, error) {
	d, err := delivery(p.Text, p.Image)
	if err != nil {
		return event.Receipt{}, err
	}
	// The other rooms, in which a client has to be to write to them, have no socket of their name.
	to := socketio.Room(p.To)
	ids, err := r.nsp.Sockets(ctx, to)
	if err != nil {
		return event.Receipt{}, err
	}
	noUser := &socketio.AckError{Code: event.CodeNoUser, Message: "the user is not connected"}
	if !slices.Equal(ids, []socketio.SocketID{p.To}) {
		return event.Receipt{}, noUser
	}
	d.From, _ = socketio.Data[event.User](s)
	d.Time = time.Now().UTC()
	result, err := emit(ctx, r.nsp.To(to), event.Whispered, d)
	if err == nil && result.LocalRecipients == 0 && !result.Published {
		err = noUser
	}
	if err != nil {
		return event.Receipt{}, err
	}
	return event.Receipt{ID: d.ID, Time: d.Time}, nil
}

func (r *rooms) typing(ctx context.Context, s *socketio.Socket, t event.TypingState) error {
	rm, user, ok := r.lock(s, t.Room)
	if !ok {
		return nil // nobody reads an answer
	}
	defer rm.mu.Unlock()
	_, err := emit(ctx, s.To(socketRoom(t.Room)), event.Typing, event.TypingUser{Room: t.Room, User: user, Active: t.Active})
	return err
}

// delivery checks a message and returns it without its author, room and time.
func delivery(text string, image *event.Image) (event.Delivery, error) {
	d := event.Delivery{ID: rand.Text(), Text: text}
	if image == nil {
		if !named(text, event.MaxText) {
			return d, invalid("a message has a text of 1 to 2000 characters, or an image")
		}
		return d, nil
	}
	if utf8.RuneCountInString(text) > event.MaxText {
		return d, invalid("a message has at most 2000 characters")
	}
	if len(image.Data) == 0 || len(image.Data) > event.MaxImageSize || utf8.RuneCountInString(image.Name) > event.MaxImageName {
		return d, invalid("an image has 1 byte to 512 KiB, and a name of at most 100 characters")
	}
	// The type that the client tells is not used: what the browsers show is one of these.
	kind := http.DetectContentType(image.Data)
	switch kind {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
	default:
		return d, invalid("the image is no PNG, JPEG, GIF or WebP")
	}
	d.Image = &event.Image{Name: image.Name, Type: kind, Size: len(image.Data), Data: image.Data}
	return d, nil
}
