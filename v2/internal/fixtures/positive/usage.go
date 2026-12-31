// Package positive is compiled, never executed.
package positive

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/internal/fixtures/clientstub"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

type Message struct {
	Text   string
	File   sio.Binary
	Nested map[string][]sio.Binary
}
type Receipt struct{ ID string }
type Credentials struct{ Token string }

var MessageEvent = sio.NewEvent[Message]("message")
var Send = sio.NewAckEvent[Message, Receipt]("send")
var Pair = sio.NewEvent[sio.Args2[string, sio.Binary]]("pair")
var PairAck = sio.NewAckEvent[string, sio.Args2[string, sio.Binary]]("pair-ack")

func Server(ctx context.Context, n *sio.Namespace, s *sio.Socket) error {
	if err := MessageEvent.Handle(n, func(context.Context, *sio.Socket, Message) error { return nil }); err != nil {
		return err
	}
	if err := Send.Handle(n, func(context.Context, *sio.Socket, Message) (Receipt, error) { return Receipt{}, nil }); err != nil {
		return err
	}
	if err := n.Use(sio.Auth[Credentials](func(context.Context, *sio.Socket, Credentials) error { return nil })); err != nil {
		return err
	}
	if err := n.OnConnect(func(context.Context, *sio.Socket) error { return nil }); err != nil {
		return err
	}
	if err := n.OnDisconnect(func(_ context.Context, _ *sio.Socket, reason string) { assertType[string](reason) }); err != nil {
		return err
	}
	if err := n.OnError(func(_ context.Context, s *sio.Socket, err error) {
		var failure *sio.AckError
		assertType[bool](errors.As(err, &failure))
	}); err != nil {
		return err
	}
	if err := MessageEvent.PlainAck().Handle(n, func(context.Context, *sio.Socket, Message) error {
		return &sio.AckError{Code: "denied", Message: "not you"}
	}); err != nil {
		return err
	}
	if err := n.Use(func(context.Context, *sio.Socket, json.RawMessage) error {
		return &sio.ConnectError{Message: "full", Data: json.RawMessage(`{"retry":7}`)}
	}); err != nil {
		return err
	}
	assertType[sio.AckEvent[Message, Receipt]](Send.PlainAck())
	if err := n.OnRaw(func(ctx context.Context, _ *sio.Socket, event sio.RawEvent) error {
		if event.Ack != nil {
			return event.Ack.Respond(ctx, parser.Arguments{Values: []json.RawMessage{json.RawMessage(`"ok"`)}})
		}
		return nil
	}); err != nil {
		return err
	}
	if err := MessageEvent.Emit(ctx, s, Message{Text: "hello", File: sio.Binary{1, 2}}); err != nil {
		return err
	}
	receipt, err := Send.EmitWithAck(ctx, s, Message{})
	if err != nil {
		return err
	}
	assertType[Receipt](receipt)
	result, err := MessageEvent.EmitTo(ctx, n.To("room").Except(s.ID()).Local(), Message{})
	if err != nil {
		return err
	}
	assertType[sio.BroadcastResult](result)
	if err := Pair.Handle(n, func(context.Context, *sio.Socket, sio.Args2[string, sio.Binary]) error { return nil }); err != nil {
		return err
	}
	return Pair.Emit(ctx, s, sio.Args2[string, sio.Binary]{First: "file", Second: sio.Binary{0, 255}})
}

func Client(ctx context.Context, c *clientstub.Client) error {
	if err := MessageEvent.HandleClient(c, func(context.Context, sio.Endpoint, Message) error { return nil }); err != nil {
		return err
	}
	if err := Send.HandleClient(c, func(context.Context, sio.Endpoint, Message) (Receipt, error) { return Receipt{}, nil }); err != nil {
		return err
	}
	if err := MessageEvent.Emit(ctx, c, Message{}); err != nil {
		return err
	}
	receipt, err := Send.EmitWithAck(ctx, c, Message{})
	if err != nil {
		return err
	}
	assertType[Receipt](receipt)
	if err := Pair.HandleClient(c, func(context.Context, sio.Endpoint, sio.Args2[string, sio.Binary]) error { return nil }); err != nil {
		return err
	}
	if err := PairAck.HandleClient(c, func(context.Context, sio.Endpoint, string) (sio.Args2[string, sio.Binary], error) {
		return sio.Args2[string, sio.Binary]{}, nil
	}); err != nil {
		return err
	}
	pair, err := PairAck.EmitWithAck(ctx, c, "file")
	if err != nil {
		return err
	}
	assertType[sio.Args2[string, sio.Binary]](pair)
	return Pair.Emit(ctx, c, sio.Args2[string, sio.Binary]{First: "file", Second: sio.Binary{0, 255}})
}

// Construction covers the creating call with ctx and an AdapterFactory taking ctx.
func Construction(ctx context.Context, factory sio.AdapterFactory) error {
	s, err := sio.NewServer(sio.Options{AckTimeout: 0, Adapter: factory})
	if err != nil {
		return err
	}
	n, err := s.Namespace(ctx, "/")
	if err != nil {
		return err
	}
	assertType[*sio.Namespace](n)
	if _, err := factory(ctx, n); err != nil {
		return err
	}
	assertType[int](s.Count())
	if err := s.Shutdown(ctx); err != nil {
		return err
	}
	return s.Close()
}

// SocketLifecycle covers what a socket tells about its connection, and its end.
func SocketLifecycle(s *sio.Socket) error {
	assertType[context.Context](s.Context())
	assertType[bool](s.Connected())
	if err := s.Disconnect(); err != nil {
		return err
	}
	return s.Close()
}

// SocketState covers the handshake, the data and the rooms of a socket.
func SocketState(ctx context.Context, n *sio.Namespace, s *sio.Socket) error {
	h := s.Handshake()
	assertType[sio.Handshake](sio.Handshake{
		Headers: h.Headers, Time: h.Time, Address: h.Address, XDomain: h.XDomain, Secure: h.Secure,
		URL: h.URL, Query: h.Query, Auth: h.Auth,
	})
	assertType[http.Header](s.RemoteHeader())
	assertType[url.URL](s.URL())
	assertType[[2]net.Addr]([2]net.Addr{s.RemoteAddr(), s.LocalAddr()})
	sio.SetData(s, Credentials{Token: "token"})
	stored, ok := sio.Data[Credentials](s)
	assertType[Credentials](stored)
	assertType[bool](ok)
	assertType[[]sio.Room](s.Rooms())
	if rooms := s.LastRooms(); len(rooms) > 0 {
		assertType[sio.BroadcastOperator](n.To(rooms...))
	}
	if _, err := MessageEvent.EmitTo(ctx, s.To("room").Except("muted"), Message{}); err != nil {
		return err
	}
	count, err := n.RoomLen(ctx, "room")
	if err != nil {
		return err
	}
	assertType[int](count)
	ids, err := n.Sockets(ctx, "room", s.ID())
	if err != nil {
		return err
	}
	assertType[[]sio.SocketID](ids)
	return s.LeaveAll()
}

// Commands covers the commands of an adapter, the flow control of a sender and the broadcast of
// a packet.
func Commands(ctx context.Context, n *sio.Namespace, s *sio.Socket) error {
	if c := n.Commands(); c != nil {
		assertType[sio.SocketCommander](c)
		all := sio.BroadcastOptions{}
		joined, err := c.SocketsJoin(ctx, all, []sio.Room{"room"})
		if err != nil {
			return err
		}
		assertType[sio.CommandResult](sio.CommandResult{LocalSockets: joined.LocalSockets, Published: joined.Published})
		if _, err := c.SocketsLeave(ctx, all, []sio.Room{"room"}); err != nil {
			return err
		}
		if _, err := c.DisconnectSockets(ctx, all, true); err != nil {
			return err
		}
	}
	if local, ok := n.LocalSockets().(sio.LocalCommander); ok {
		if err := local.Join(s.ID(), []sio.Room{"room"}); err != nil {
			return err
		}
		if err := local.Leave(s.ID(), []sio.Room{"room"}); err != nil {
			return err
		}
		if err := local.Disconnect(s.ID(), false); err != nil {
			return err
		}
	}
	result, err := n.To("room").SendPacket(ctx, parser.Packet{Type: parser.Event, Data: json.RawMessage(`["message",1,2,3]`)})
	if err != nil {
		return err
	}
	assertType[sio.BroadcastResult](result)
	return s.Flush(ctx)
}

// Volatile covers the messages that a client that is not ready for them does not get.
func Volatile(ctx context.Context, n *sio.Namespace, s *sio.Socket) error {
	assertType[sio.Endpoint](s.Volatile())
	if err := MessageEvent.Emit(ctx, s.Volatile(), Message{}); err != nil {
		return err
	}
	receipt, err := Send.EmitWithAck(ctx, s.Volatile(), Message{})
	if err != nil && !errors.Is(err, sio.ErrVolatileDropped) {
		return err
	}
	assertType[Receipt](receipt)
	result, err := MessageEvent.EmitTo(ctx, n.To("room").Volatile().Except(s.ID()), Message{})
	assertType[sio.BroadcastResult](result)
	return err
}

// Dynamic covers the namespaces that a rule creates for the clients that ask for them.
func Dynamic(ctx context.Context, s *sio.Server) error {
	if err := s.NamespaceFunc(sio.DynamicNamespace{
		Pattern: "/room/*",
		Match: func(_ context.Context, name string, h sio.Handshake) bool {
			assertType[sio.Handshake](h)
			return name == "/room/1"
		},
		Setup: func(_ context.Context, n *sio.Namespace) error {
			return MessageEvent.Handle(n, func(context.Context, *sio.Socket, Message) error { return nil })
		},
		Max: 100, Idle: time.Minute,
	}); err != nil {
		return err
	}
	for _, n := range s.DynamicNamespaces("/room/*") {
		assertType[string](n.Pattern())
		if _, err := MessageEvent.EmitTo(ctx, n.To(), Message{}); err != nil && !errors.Is(err, sio.ErrNamespaceClosed) {
			return err
		}
	}
	assertType[string](sio.SocketInfo{Pattern: "/room/*"}.Pattern)
	assertType[string](sio.BroadcastInfo{Pattern: "/room/*"}.Pattern)
	return nil
}

// Observation covers an observer of the server and its snapshot.
func Observation(s *sio.Server) error {
	kinds := map[sio.ObservationKind]int{
		sio.ObserveNamespaceCreated: 0, sio.ObserveSocketConnected: 0, sio.ObserveSocketDisconnected: 0,
		sio.ObserveRoomJoined: 0, sio.ObserveRoomLeft: 0, sio.ObserveDataUpdated: 0,
		sio.ObserveEventReceived: 0, sio.ObserveEventSent: 0, sio.ObserveNamespaceRemoved: 0,
	}
	var mu sync.Mutex
	stop, err := s.Observe(sio.Observer{Events: true, Notify: func(o sio.Observation) {
		mu.Lock()
		defer mu.Unlock()
		kinds[o.Kind]++
		assertType[sio.Observation](sio.Observation{
			Kind: o.Kind, Watermark: o.Watermark, Time: o.Time, Info: o.Info, Socket: o.Socket,
			Rooms: o.Rooms, Room: o.Room, Reason: o.Reason, Packet: o.Packet,
		})
	}})
	if err != nil {
		return err
	}
	assertType[func()](stop)
	defer stop()
	assertType[[]sio.NamespaceInfo](s.Namespaces())
	snapshot := s.Snapshot(1000)
	assertType[sio.Watermark](snapshot.Watermark)
	for _, n := range snapshot.Namespaces {
		assertType[sio.NamespaceInfo](sio.NamespaceInfo{Name: n.Name, Sockets: n.Sockets})
	}
	for _, x := range snapshot.Sockets {
		assertType[sio.SocketSnapshot](sio.SocketSnapshot{Info: x.Info, Socket: x.Socket, Rooms: x.Rooms})
		assertType[sio.RemoteSocket](x.Socket.Snapshot())
		assertType[sio.Snapshot](s.Snapshot(1, x.Socket))
	}
	return nil
}

// assertType proves assignability to the explicitly supplied result type. Like
// the rest of this fixture it is compiled, never executed.
func assertType[T any](T) {}

// Serve proves that Server is an http.Handler (roadmap 2.1).
func Serve(addr string, s *sio.Server) error { return http.ListenAndServe(addr, s) }
