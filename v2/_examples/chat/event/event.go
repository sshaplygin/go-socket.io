// Package event has the events of the namespace /chat: the contract between the server, the page, the
// command line client and the load client.
//
// An event that is answered follows the error-first convention of socketio.AckEvent: a JavaScript client
// gets (err, result), where err is null or {code, message}, and a Go client an *socketio.AckError. The codes
// are the constants below.
package event

import (
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// Namespace is the namespace of the events.
const Namespace = "/chat"

// The limits of what a client sends. The texts are counted in characters. Together they keep a History
// below the 1 MiB that an event can have.
const (
	MaxNickname  = 32
	MaxRoomName  = 64
	MaxText      = 2000
	MaxImageName = 100
	MaxImageSize = 512 << 10 // bytes
	MaxMembers   = 500       // of a room
	MaxRooms     = 10        // that a client is in at a time
	MaxHistory   = 50        // messages that a room keeps
)

// The codes of the answers to a client whose event was refused.
const (
	CodeInvalid      = "invalid"        // a value is empty, too long or no image
	CodeNotMember    = "not_a_member"   // the client is not in the room
	CodeNoUser       = "no_such_user"   // nobody has the socket ID
	CodeRoomFull     = "room_full"      // the room has MaxMembers
	CodeTooManyRooms = "too_many_rooms" // the client is in MaxRooms, or the server keeps no more rooms
)

// Credentials are the payload of the CONNECT: auth of the JavaScript client.
type Credentials struct {
	Nickname string `json:"nickname"`
}

// User is a client. Nicknames are not unique, socket IDs are. A client that connects again is another user.
type User struct {
	ID       socketio.SocketID `json:"id"`
	Nickname string            `json:"nickname"`
}

// Image is an attachment. The server finds the type and the size in the data. The messages of a History
// have no data.
type Image struct {
	Name string          `json:"name,omitempty"`
	Type string          `json:"type,omitempty"`
	Size int             `json:"size,omitempty"`
	Data socketio.Binary `json:"data,omitempty"`
}

// Post is a message that a client sends to a room that it is in. It has a text, an image or both.
type Post struct {
	Room  string `json:"room"`
	Text  string `json:"text"`
	Image *Image `json:"image,omitempty"`
}

// DirectPost is a message that a client sends to one user.
type DirectPost struct {
	To    socketio.SocketID `json:"to"`
	Text  string            `json:"text"`
	Image *Image            `json:"image,omitempty"`
}

// Receipt is the answer to a Post and to a DirectPost: the ID and the time of the Delivery.
type Receipt struct {
	ID   string    `json:"id"`
	Time time.Time `json:"time"`
}

// Delivery is a message that the server sends to everyone but its author. Room is empty in a direct one.
type Delivery struct {
	ID    string    `json:"id"`
	Time  time.Time `json:"time"`
	Room  string    `json:"room,omitempty"`
	From  User      `json:"from"`
	Text  string    `json:"text"`
	Image *Image    `json:"image,omitempty"`
}

// TypingState tells that a client types in a room, or has stopped.
type TypingState struct {
	Room   string `json:"room"`
	Active bool   `json:"active"`
}

// TypingUser is the TypingState of another user.
type TypingUser struct {
	Room   string `json:"room"`
	User   User   `json:"user"`
	Active bool   `json:"active"`
}

// RoomHistory is the state of a room for a client that joins it. The messages and presences that follow
// it on the connection are those that it does not have.
type RoomHistory struct {
	Room     string     `json:"room"`
	Members  []User     `json:"members"`  // the client included
	Messages []Delivery `json:"messages"` // the last MaxHistory ones, the oldest first
}

// RoomPresence tells the members of a room that another user has joined or left it.
type RoomPresence struct {
	Room   string `json:"room"`
	User   User   `json:"user"`
	Online bool   `json:"online"`
}

// The events that a client sends. Join and Leave have the name of the room.
var (
	Join      = socketio.NewAckEvent[string, struct{}]("join")
	Leave     = socketio.NewAckEvent[string, struct{}]("leave")
	Message   = socketio.NewAckEvent[Post, Receipt]("message")
	Direct    = socketio.NewAckEvent[DirectPost, Receipt]("direct")
	SetTyping = socketio.NewEvent[TypingState]("typing")
)

// The events that the server sends.
var (
	Delivered = socketio.NewEvent[Delivery]("message")
	Whispered = socketio.NewEvent[Delivery]("direct")
	Typing    = socketio.NewEvent[TypingUser]("typing")
	History   = socketio.NewEvent[RoomHistory]("history")
	Presence  = socketio.NewEvent[RoomPresence]("presence")
)
