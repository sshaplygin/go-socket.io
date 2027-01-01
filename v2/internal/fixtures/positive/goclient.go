package positive

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

var (
	_ sio.ClientRegistration = (*client.Client)(nil)
	_ sio.ClientRegistration = (*client.Socket)(nil)
)

// UseGoClient sets every option and callback of the Go client and uses the event descriptors on it.
func UseGoClient(ctx context.Context) error {
	options := []client.Option{
		client.WithPath("/socket.io"),
		client.WithQuery(url.Values{"key": {"value"}}),
		client.WithHeader(http.Header{"X-Key": {"value"}}),
		client.WithAuth(json.RawMessage(`{"token":"value"}`)),
		client.WithTimeout(time.Second),
		client.WithCloseTimeout(time.Second),
		client.WithWriteBufferSize(64),
		client.WithMaxMessageSize(1 << 20),
		client.WithLogger(slog.Default()),
		client.WithTransports(polling.Default, websocket.Default),
		client.WithReconnection(true),
		client.WithReconnectionAttempts(10),
		client.WithReconnectionDelay(time.Second),
		client.WithReconnectionDelayMax(5 * time.Second),
		client.WithRandomizationFactor(0.5),
	}
	c, err := client.New("http://127.0.0.1:8000/chat", options...)
	if errors.Is(err, client.ErrEmptyAddr) || err != nil {
		return err
	}
	c.OnConnect(func(ctx context.Context, cl *client.Client) error {
		_, err := Send.EmitWithAck(ctx, cl, Message{})
		return err
	})
	c.OnDisconnect(func(_ context.Context, cl *client.Client, reason string) { _, _ = cl.ID(), reason })
	c.OnError(func(context.Context, *client.Client, error) {})
	c.OnReconnectAttempt(func(attempt int) { _ = attempt })
	c.OnReconnect(func(attempt int) { _ = attempt })
	c.OnReconnectError(func(err error) { _ = errors.Is(err, client.ErrConnectTimeout) })
	c.OnReconnectFailed(func() {})
	if err := MessageEvent.HandleClient(c, func(context.Context, sio.Endpoint, Message) error { return nil }); err != nil {
		return err
	}
	if err := Send.PlainAck().HandleClient(c, func(context.Context, sio.Endpoint, Message) (Receipt, error) {
		return Receipt{}, nil
	}); err != nil {
		return err
	}
	if err := c.RegisterEvent("raw", func(context.Context, sio.Endpoint, sio.RawEvent) error { return nil }); err != nil {
		return err
	}
	if err := c.Connect(ctx); errors.Is(err, client.ErrConnectTimeout) || err != nil {
		return err
	}
	assertType[bool](c.Connected())
	assertType[sio.SocketID](c.ID())
	if err := MessageEvent.Emit(ctx, c, Message{}); err != nil {
		return err
	}
	if err := c.SendPacket(ctx, parser.Packet{Type: parser.Event}); err != nil {
		return err
	}
	if _, err := c.RequestAck(ctx, parser.Packet{Type: parser.Event}); err != nil {
		return err
	}
	assertType[sio.Endpoint](c.Volatile())
	if err := useSocket(ctx, c.Socket("/news")); err != nil {
		return err
	}
	return c.Close()
}

// useSocket sets every callback of another namespace on the connection of a client.
func useSocket(ctx context.Context, s *client.Socket) error {
	s.SetAuth(json.RawMessage(`{"token":"value"}`))
	s.OnConnect(func(ctx context.Context, s *client.Socket) error { return MessageEvent.Emit(ctx, s, Message{}) })
	s.OnDisconnect(func(_ context.Context, s *client.Socket, reason string) { _, _ = s.ID(), reason })
	s.OnError(func(context.Context, *client.Socket, error) {})
	if err := MessageEvent.HandleClient(s, func(context.Context, sio.Endpoint, Message) error { return nil }); err != nil {
		return err
	}
	if err := s.RegisterEvent("raw", func(context.Context, sio.Endpoint, sio.RawEvent) error { return nil }); err != nil {
		return err
	}
	if err := s.Connect(ctx); err != nil {
		return err
	}
	assertType[string](s.Name())
	assertType[bool](s.Connected())
	assertType[sio.SocketID](s.ID())
	if _, err := Send.EmitWithAck(ctx, s.Volatile(), Message{}); err != nil && !errors.Is(err, sio.ErrVolatileDropped) {
		return err
	}
	if err := s.SendPacket(ctx, parser.Packet{Type: parser.Event}); err != nil {
		return err
	}
	if _, err := s.RequestAck(ctx, parser.Packet{Type: parser.Event}); err != nil {
		return err
	}
	return s.Disconnect()
}
