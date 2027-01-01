// Package client is the Socket.IO client: protocol v5 over Engine.IO v4, for the server of this
// module and for a Node server of version 3 or 4.
//
// Handlers and emits use the event descriptors of package socketio:
//
//	var chat = socketio.NewEvent[string]("chat")
//	var join = socketio.NewAckEvent[string, int]("join")
//
//	cl, err := client.New("http://127.0.0.1:8000/rooms", client.WithAuth(json.RawMessage(`{"token":"t"}`)))
//	if err != nil {
//		return err
//	}
//	defer cl.Close()
//	err = chat.HandleClient(cl, func(ctx context.Context, _ socketio.Endpoint, text string) error {
//		fmt.Println(text)
//		return nil
//	})
//	if err != nil {
//		return err
//	}
//	if err := cl.Connect(ctx); err != nil {
//		return err
//	}
//	members, err := join.EmitWithAck(ctx, cl, "go")
//
// # Life of a client
//
// A new client dials nothing. Connect connects it to the namespace that the path of the address
// names. The client ends with Close, with a DISCONNECT or a rejection of the server, with an
// error of OnConnect, with a Connect that fails, and with a reconnection that gives up. Connect
// connects an ended client again, with the same options, callbacks and handlers. An error of
// OnConnect ends nothing when its connection has ended, or can send nothing any more
// (Client.OnConnect).
//
// When the session is lost, the client reconnects: it dials after a delay that grows from
// WithReconnectionDelay to WithReconnectionDelayMax, until a dial opens a session, or
// WithReconnectionAttempts of them have failed. Then it sends the CONNECT with the payload of
// WithAuth again, and OnConnect runs again. WithReconnection(false) makes the loss the end of the
// client. OnReconnectAttempt, OnReconnect, OnReconnectError and OnReconnectFailed follow the
// reconnection, at the same time as the callbacks below.
//
// What is emitted before the CONNECT ack waits for it, on a new client and during a reconnection
// too, and from the moment in which a session can send nothing any more, within WithWriteBufferSize. When the client ends, everything that waits is discarded, and
// until the next Connect an emit returns an error that matches socketio.ErrSocketClosed.
//
// # Several namespaces
//
// Client.Socket returns the socket of another namespace. All sockets of a client share its session
// and its reconnection:
//
//	news := cl.Socket("/news")
//	news.SetAuth(json.RawMessage(`{"token":"n"}`))
//	news.OnConnect(func(ctx context.Context, s *client.Socket) error { return nil })
//	if err := headline.HandleClient(news, show); err != nil {
//		return err
//	}
//	if err := news.Connect(ctx); err != nil {
//		return err
//	}
//
// A socket has a life of its own, as described above for the client: Socket.Disconnect, a DISCONNECT
// or a rejection of the server and an error of its OnConnect end that socket, and the session goes
// on as long as another one is connected or to be connected. The methods of Client act on the socket
// of the namespace in the address. Client.Close ends all of them, and so do a first dial that fails,
// a reconnection that gives up, and the loss of the session with WithReconnection(false).
//
// # Callbacks
//
// The callbacks and the event handlers of a namespace run one at a time, on a goroutine of the
// namespace that reads no packet: heartbeats and acknowledgements go on meanwhile, so all of them can
// call EmitWithAck and every other method. For each connection OnConnect comes first, then the
// events in the order in which they arrived, then OnDisconnect, and then the next connection. Behind
// a callback that blocks, only the last connection that the server has acknowledged waits: one that
// has ended before it gets no call (Client.OnConnect). The
// events that wait are bounded: one more than 1024, or than 8 MiB of payloads, ends the session
// with "handler queue full" and discards those that wait in this namespace.
//
// An event that arrived before the server disconnected the client, or before the session was
// lost, is handled all the same, with a ctx that is done. Over polling that includes the answer to
// the poll in flight when a request to send fails: a server that ends the session refuses that request
// beside its last answer. The client waits for that answer for 1 s at most. It is still connected then,
// and can send nothing: an emit waits for the next connection, and an answer to an event returns an
// error that matches socketio.ErrSocketClosed. After Close, and after an error of OnConnect, no further
// event is handled.
//
// The ctx of a callback or handler is done when its connection ends, or can send nothing any more. Pass it to what the callback
// emits: an emit whose ctx is done sends nothing, so nothing of an old connection reaches the
// next one. A panic in a callback is not recovered, and runtime.Goexit counts as an error.
package client
