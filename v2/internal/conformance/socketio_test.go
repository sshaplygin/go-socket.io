//go:build conformance

package conformance

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// socketIOTests is the number of tests of testdata/socket.io-protocol/test-suite.js.
const socketIOTests = 32

// TestSocketIOProtocol runs the Socket.IO v5 suite of the protocol specification, with the
// options it expects, against the server that its README describes: "/" and "/custom" send the
// credentials of the client back, and "/" echoes two events.
func TestSocketIOProtocol(t *testing.T) {
	srv, err := socketio.NewServer(socketio.Options{Engine: *suiteOptions()})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer func() { _ = srv.Close() }()
	for _, name := range []string{"/", "/custom"} {
		n, err := srv.Namespace(context.Background(), name)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(n.OnConnect(sendAuth), n.OnRaw(sendBack(name))); err != nil {
			t.Fatal(err)
		}
	}
	runSuite(t, "../socket.io-protocol/test-suite.js", socketIOTests, ts.Listener.Addr())
}

// sendAuth sends the credentials of the client, {} without any, as Node has them.
func sendAuth(ctx context.Context, socket *socketio.Socket) error {
	auth := socket.Handshake().Auth
	if auth == nil {
		auth = json.RawMessage("{}")
	}
	return socketio.NewEvent[json.RawMessage]("auth").Emit(ctx, socket, auth)
}

// sendBack returns the arguments of "message" in an event of the namespace and those of
// "message-with-ack" in the acknowledgement.
func sendBack(namespace string) socketio.RawHandler {
	return func(ctx context.Context, socket *socketio.Socket, e socketio.RawEvent) error {
		switch {
		case e.Name == "message":
			p, err := parser.EventPacket(namespace, nil, "message-back", e.Args)
			if err != nil {
				return err
			}
			return socket.SendPacket(ctx, p)
		case e.Name == "message-with-ack" && e.Ack != nil:
			return e.Ack.Respond(ctx, e.Args)
		}
		return errors.New("the suite sends no other event")
	}
}
