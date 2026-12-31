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
// connects an ended client again, with the same options, callbacks and handlers.
//
// When the session is lost, the client reconnects: it dials after a delay that grows from
// WithReconnectionDelay to WithReconnectionDelayMax, until a dial opens a session, or
// WithReconnectionAttempts of them have failed. Then it sends the CONNECT with the payload of
// WithAuth again, and OnConnect runs again. WithReconnection(false) makes the loss the end of the
// client. OnReconnectAttempt, OnReconnect, OnReconnectError and OnReconnectFailed follow the
// reconnection, at the same time as the callbacks below.
//
// What is emitted before the CONNECT ack waits for it, on a new client and during a reconnection
// too, within WithWriteBufferSize. When the client ends, everything that waits is discarded, and
// until the next Connect an emit returns an error that matches socketio.ErrSocketClosed.
//
// # Callbacks
//
// The callbacks and the event handlers of a client run one at a time, on a goroutine of the
// client that reads no packet: heartbeats and acknowledgements go on meanwhile, so all of them can
// call EmitWithAck and every other method. For each connection OnConnect comes first, then the
// events in the order in which they arrived, then OnDisconnect, and then the next connection. The
// events that wait are bounded: one more than 1024, or than 8 MiB of payloads, ends the session
// with "handler queue full" and discards those that wait.
//
// An event that arrived before the server disconnected the client, or before the session was
// lost, is handled all the same, with a ctx that is done. After Close, and after an error of
// OnConnect, no further event is handled.
//
// The ctx of a callback or handler is done when its connection ends. Pass it to what the callback
// emits: an emit whose ctx is done sends nothing, so nothing of an old connection reaches the
// next one. A panic in a callback is not recovered, and runtime.Goexit counts as an error.
package client
