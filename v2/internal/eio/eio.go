// Package eio holds what package socketio uses of its Engine.IO server without exporting it.
package eio

import "io"

// Settled returns the channel of server, an *engineio.Server, that is closed once the server is
// closed and has nothing left of what it counts:
//
//   - each request that can open a session, from the moment in which it learns that the server
//     is not closed until its handler has returned, whether it opens a session or not;
//   - each session, from its creation until its SessionClose hook, with the record of the close,
//     has returned. A session that fails to open, or whose opening a hook or a log handler
//     ends, has no SessionClose and leaves the count when its opening is over.
//
// A closed server refuses a request that would open a session and does not count it, so the
// count only falls after Close, and the channel is closed once. The server leaves the count in
// deferred calls: a hook, a log handler, a RequestChecker or a ConnInitor that panics or ends its
// goroutine with runtime.Goexit takes nothing out of it for ever. Sessions that the caller of
// Accept got stay in the count until that caller closes them.
//
// Package engineio sets it; socketio.Server.Shutdown waits for the channel.
var Settled func(server io.Closer) <-chan struct{}
