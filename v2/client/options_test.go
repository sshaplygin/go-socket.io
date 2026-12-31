package client

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

func TestNew(t *testing.T) {
	t.Run("address", func(t *testing.T) {
		for _, tc := range []struct{ addr, url, namespace string }{
			{"http://host:1", "http://host:1/socket.io/", "/"},
			{"http://host:1/", "http://host:1/socket.io/", "/"},
			{"https://host/chat?token=t", "https://host/socket.io/?token=t", "/chat"},
			{"http://host/a/b%20c", "http://host/socket.io/", "/a/b c"},
		} {
			c, err := New(tc.addr)
			require.NoError(t, err)
			require.Equal(t, tc.url, c.url)
			require.Equal(t, tc.namespace, c.base.name)
		}
		c, err := New("http://host/?a=1&b=2", WithPath("/live"), WithQuery(url.Values{"b": {"3", "4"}}))
		require.NoError(t, err)
		require.Equal(t, "http://host/live/?a=1&b=3&b=4", c.url)
	})

	t.Run("refused", func(t *testing.T) {
		_, err := New("")
		require.ErrorIs(t, err, ErrEmptyAddr)
		_, err = New("http://ho st")
		require.Error(t, err)
		_, err = New("http://host/a,b")
		require.ErrorContains(t, err, `"/a,b" cannot be the name`)
		for _, transports := range [][]transport.Transport{
			{}, {websocket.Default, nil}, {(*websocket.Transport)(nil)}, {(*polling.Transport)(nil)},
		} {
			_, err = New("http://host", WithTransports(transports...))
			require.ErrorIs(t, err, errNoTransport)
		}
		for _, auth := range []string{`"secret"`, `{"token":"secret"`, `null`, `{"token":"secret` + strings.Repeat("x", 100) + `"}`} {
			_, err = New("http://host", WithAuth(json.RawMessage(auth)), WithMaxMessageSize(100))
			require.Error(t, err)
			require.NotContains(t, err.Error(), "secret")
			require.Equal(t, len(auth) > 100, isTooLarge(err))
		}
	})

	t.Run("defaults", func(t *testing.T) {
		c, err := New("http://host", nil, WithWriteBufferSize(-1), WithMaxMessageSize(0), WithTimeout(0))
		require.NoError(t, err)
		require.Equal(t, 1024, c.options.writeBufferSize)
		require.Equal(t, 20*time.Second, c.options.timeout)
		require.Equal(t, 1<<20, c.options.limits.MaxEventBytes)
		require.Equal(t, 8<<20, c.options.queueBytes)
		require.True(t, c.options.reconnection)
		require.Zero(t, c.options.reconnectionAttempts)
		require.Len(t, c.dialer.Transports, 2)
		require.Equal(t, "polling", c.dialer.Transports[0].Name())
		require.Equal(t, "websocket", c.dialer.Transports[1].Name(), "the dialer starts with the last one")
	})

	t.Run("size", func(t *testing.T) {
		ws, poll := &websocket.Transport{MaxPayload: 1}, &polling.Transport{MaxPayload: 1}
		c, err := New("http://host", WithTransports(poll, ws), WithMaxMessageSize(9<<20))
		require.NoError(t, err)
		require.Equal(t, 9<<20, c.options.limits.MaxEventBytes)
		require.Equal(t, 9<<20, c.options.queueBytes)
		require.Equal(t, 9<<20, c.dialer.Transports[0].(*polling.Transport).MaxPayload)
		require.Equal(t, 9<<20, c.dialer.Transports[1].(*websocket.Transport).MaxPayload)
		require.Equal(t, []int{1, 1}, []int{ws.MaxPayload, poll.MaxPayload}, "those of the application do not change")
	})

	t.Run("copies", func(t *testing.T) {
		header, query, auth := http.Header{"X-A": {"1"}}, url.Values{"q": {"1"}}, json.RawMessage(`{"a":1}`)
		c, err := New("http://host", WithHeader(header), WithQuery(query), WithAuth(auth))
		require.NoError(t, err)
		header["X-A"][0], query["q"][0], auth[2] = "2", "2", 'b'
		require.Equal(t, "1", c.options.header.Get("X-A"))
		require.Contains(t, c.url, "q=1")
		require.Equal(t, `0{"a":1}`, string(c.base.hello.Messages()[0].Data))
	})
}

func isTooLarge(err error) bool { return errors.Is(err, socketio.ErrMessageTooLarge) }
