// Chat server logic shared by the chat examples. It ports index.js of the Socket.IO chat example,
// https://github.com/socketio/socket.io/blob/7a70f63499e2be66b072543db8ebf928b6923633/examples/chat/index.js
// (MIT license, see asset/LICENSE-socket.io-chat), to this library.
//
// This file is byte-identical in every example that has it and builds; "make examples" fails when a
// copy differs.
package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// user is the data of a socket that has sent "add user".
type user struct {
	Name string `json:"name"`
}

// typist is the payload of "typing" and "stop typing". As in upstream, where JSON.stringify drops an
// undefined username, that of a socket without a user has none, while an empty name is sent as "".
type typist struct {
	Username *string `json:"username,omitempty"`
}

// count is the payload of "login", "user joined" and "user left".
type count struct {
	Username *string `json:"username,omitempty"`
	NumUsers int     `json:"numUsers"`
}

// message is the payload of "new message" to the clients.
type message struct {
	Username *string `json:"username,omitempty"`
	Message  string  `json:"message"`
}

// The events that a client sends.
var (
	addUser    = socketio.NewEvent[string]("add user")
	newMessage = socketio.NewEvent[string]("new message")
	typing     = socketio.NewEvent[struct{}]("typing")
	stopTyping = socketio.NewEvent[struct{}]("stop typing")
)

// The events that the server sends.
var (
	loggedIn      = socketio.NewEvent[count]("login")
	userJoined    = socketio.NewEvent[count]("user joined")
	userLeft      = socketio.NewEvent[count]("user left")
	userMessage   = socketio.NewEvent[message]("new message")
	userTyping    = socketio.NewEvent[typist]("typing")
	userNotTyping = socketio.NewEvent[typist]("stop typing")
)

// registerChat creates the namespace "/" with the chat.
func registerChat(ctx context.Context, srv *socketio.Server) error {
	chat, err := srv.Namespace(ctx, "/")
	if err != nil {
		return err
	}

	// The handlers of one socket run one after another, those of different sockets at the same time.
	// The lock is held while the count is sent, so that every client gets the counts in their order.
	var (
		mu       sync.Mutex
		numUsers int
	)

	return errors.Join(
		// "add user" announces the socket under a name; a second one is ignored.
		addUser.Handle(chat, func(ctx context.Context, s *socketio.Socket, name string) error {
			if _, added := socketio.Data[user](s); added {
				return nil
			}
			socketio.SetData(s, user{Name: name})

			mu.Lock()
			defer mu.Unlock()
			numUsers++
			toOthers(ctx, s, userJoined, count{Username: &name, NumUsers: numUsers})
			return loggedIn.Emit(ctx, s, count{NumUsers: numUsers})
		}),
		newMessage.Handle(chat, func(ctx context.Context, s *socketio.Socket, text string) error {
			toOthers(ctx, s, userMessage, message{Username: username(s), Message: text})
			return nil
		}),
		typing.Handle(chat, func(ctx context.Context, s *socketio.Socket, _ struct{}) error {
			toOthers(ctx, s, userTyping, typist{Username: username(s)})
			return nil
		}),
		stopTyping.Handle(chat, func(ctx context.Context, s *socketio.Socket, _ struct{}) error {
			toOthers(ctx, s, userNotTyping, typist{Username: username(s)})
			return nil
		}),
		chat.OnDisconnect(func(ctx context.Context, s *socketio.Socket, reason string) {
			slog.InfoContext(ctx, "chat: disconnected", "socket", s.ID(), "reason", reason)
			if name := username(s); name != nil {
				mu.Lock()
				defer mu.Unlock()
				numUsers--
				toOthers(ctx, s, userLeft, count{Username: name, NumUsers: numUsers})
			}
		}),
	)
}

// username returns the name of the user of s, or nil before "add user".
func username(s *socketio.Socket) *string {
	if u, added := socketio.Data[user](s); added {
		return &u.Name
	}
	return nil
}

// toOthers sends an event to every client but s. The context of a handler ends when its client leaves, and
// the others get the event all the same. The error names the recipients that have left or read too slowly;
// the server ends those by itself.
func toOthers[T any](ctx context.Context, s *socketio.Socket, event socketio.Event[T], v T) {
	_, _ = event.EmitTo(context.WithoutCancel(ctx), s.To(), v)
}
