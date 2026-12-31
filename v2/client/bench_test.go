package client

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// BenchmarkEmitWithAck is one request of the client and the answer of the server over a websocket
// connection on the loopback interface, the server included.
func BenchmarkEmitWithAck(b *testing.B) {
	quiet := slog.New(slog.DiscardHandler)
	srv, err := socketio.NewServer(socketio.Options{Logger: quiet})
	require.NoError(b, err)
	n, err := srv.Namespace(bg, "/")
	require.NoError(b, err)
	echo := socketio.NewAckEvent[string, string]("echo")
	require.NoError(b, echo.Handle(n, func(_ context.Context, _ *socketio.Socket, v string) (string, error) { return v, nil }))
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer func() { require.NoError(b, srv.Close()) }()
	cl, err := New(ts.URL, WithTransports(websocket.Default), WithLogger(quiet))
	require.NoError(b, err)
	defer func() { require.NoError(b, cl.Close()) }()
	require.NoError(b, cl.Connect(bg))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := echo.EmitWithAck(bg, cl, "hello"); err != nil {
			b.Fatal(err)
		}
	}
}
