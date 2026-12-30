package socketio

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	eiosession "github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// shake is a quietConn that a given request has opened.
type shake struct {
	quietConn
	request engineio.HandshakeRequest
}

func (c shake) HandshakeRequest() engineio.HandshakeRequest { return c.request }

// shaken returns a socket of n on a session that r has opened, with the CONNECT payload auth.
func shaken(t testing.TB, n *Namespace, r engineio.HandshakeRequest, auth string) *Socket {
	t.Helper()
	ses := newSession(n.srv, shake{quietConn{id: "sid"}, r})
	require.True(t, n.srv.track(ses))
	p := parser.Packet{Type: parser.Connect, Namespace: n.name}
	if auth != "" {
		p.Data = json.RawMessage(auth)
	}
	require.NoError(t, ses.handle(p))
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.sockets[n.name]
}

func parseURL(t testing.TB, raw string) url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err)
	return *u
}

// snapshot returns the RemoteSocket of s, and its handshake decoded.
func snapshot(t testing.TB, s *Socket) (RemoteSocket, map[string]any) {
	t.Helper()
	r, ok := s.nsp.LocalSockets().Snapshot(s.ID())
	require.True(t, ok)
	return r, decoded(t, r.Handshake)
}

func decoded(t testing.TB, raw json.RawMessage) map[string]any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var h map[string]any
	require.NoError(t, d.Decode(&h), "%s", raw)
	return h
}

func TestHandshake(t *testing.T) {
	// The first request opens the session over polling and the upgrade has another query,
	// other headers and another connection.
	t.Run("polling and upgrade", func(t *testing.T) {
		requests := make(chan string, 64) // the remote addresses
		f := start(t, Options{}, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if len(requests) < cap(requests) {
					requests <- r.RemoteAddr
				}
				h.ServeHTTP(w, r)
			})
		})
		f.namespace("/")
		const query = "?EIO=4&transport=polling&token=a%20b&token=last&empty="
		req, err := http.NewRequest(http.MethodGet, f.url+query, nil)
		require.NoError(t, err)
		req.Header = http.Header{
			"Authorization": {"Bearer secret"}, "Cookie": {"a=1"}, "Origin": {"http://page.test"},
			"X-Many": {"1", "2"}, "User-Agent": {"test"}, "Accept-Encoding": {"identity"},
		}
		sent := req.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		var open struct{ SID string }
		require.NoError(t, json.Unmarshal(body[1:], &open))
		p := &poller{t: t, url: f.url + "?EIO=4&transport=polling&sid=" + open.SID, sid: open.SID}
		before := time.Now()
		require.Equal(t, http.StatusOK, p.post(`40{"token":"secret"}`))
		p.poll()
		after := time.Now()
		s := f.socket(f.session(p.sid), "/")
		remote, host := receive(t, requests), req.URL.Host

		h := s.Handshake()
		sent.Set("Host", host)
		require.Equal(t, sent, h.Headers)
		require.Equal(t, sent, s.RemoteHeader())
		require.WithinRange(t, h.Time, before, after)
		require.Equal(t, remote, h.Address)
		require.True(t, h.XDomain)
		require.False(t, h.Secure)
		require.Equal(t, "/socket.io/"+query, h.URL.String())
		require.Equal(t, h.URL, s.URL())
		require.Equal(t, url.Values{"EIO": {"4"}, "transport": {"polling"}, "token": {"a b", "last"}, "empty": {""}}, h.Query)
		require.JSONEq(t, `{"token":"secret"}`, string(h.Auth))
		require.Equal(t, remote, s.RemoteAddr().String())
		require.Equal(t, host, s.LocalAddr().String())

		first, _ := snapshot(t, s)
		require.NotContains(t, string(first.Handshake), "secret")

		u, err := url.Parse(f.url + "?EIO=4&transport=websocket&other=1&sid=" + p.sid)
		require.NoError(t, err)
		ws, err := websocket.Default.Dial(u, http.Header{"X-Many": {"3"}})
		require.NoError(t, err)
		defer func() { _ = ws.Close() }()
		write := func(pt packet.Type, data string) {
			w, err := ws.NextWriter(frame.String, pt)
			require.NoError(t, err)
			_, err = io.WriteString(w, data)
			require.NoError(t, err)
			require.NoError(t, w.Close())
		}
		write(packet.PING, "probe")
		_, pt, r, err := ws.NextReader()
		require.NoError(t, err)
		require.Equal(t, packet.PONG, pt)
		require.NoError(t, r.Close())
		write(packet.UPGRADE, "")
		require.Eventually(t, func() bool {
			return s.ses.conn.(*eiosession.Session).Transport() == "websocket"
		}, waitFor, time.Millisecond)

		require.Equal(t, h, s.Handshake())
		require.Equal(t, sent, s.RemoteHeader())
		require.Equal(t, h.URL, s.URL())
		second, _ := snapshot(t, s)
		require.Equal(t, string(first.Handshake), string(second.Handshake))
		require.Equal(t, string(first.Handshake), string(encodeHandshake(s.request())), "encoded anew")
		require.Equal(t, ws.LocalAddr().String(), s.RemoteAddr().String(), "the current connection")
		require.Equal(t, ws.RemoteAddr().String(), s.LocalAddr().String())
		require.NotEqual(t, remote, s.RemoteAddr().String())
	})

	t.Run("websocket", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		f.url += "?token=a&token=b"
		p := f.dial(nil)
		s := f.connect(p, "/")
		h := s.Handshake()
		require.Equal(t, []string{"a", "b"}, h.Query["token"])
		require.Equal(t, "websocket", h.Query.Get("transport"))
		require.Equal(t, "yes", h.Headers.Get("X-Test"))
		require.Equal(t, p.conn.RemoteAddr().String(), h.Headers.Get("Host"))
		require.Equal(t, p.conn.LocalAddr().String(), h.Address)
		require.False(t, h.XDomain)
		require.Nil(t, h.Auth)
		require.Equal(t, h.Address, s.RemoteAddr().String())
		require.Equal(t, p.conn.RemoteAddr().String(), s.LocalAddr().String())

		// The caller owns every result.
		want := s.Handshake()
		want.Headers = want.Headers.Clone() // else a change of a shared one changes both
		want.Query = url.Values(http.Header(want.Query).Clone())
		changed, header, u := s.Handshake(), s.RemoteHeader(), s.URL()
		changed.Headers.Set("X-Test", "changed")
		changed.Headers["X-Test"][0] = "changed"
		changed.Query["token"][0] = "changed"
		header["X-Test"][0] = "changed"
		header.Del("Host")
		u.Path, u.RawQuery = "changed", ""
		require.Equal(t, want, s.Handshake())

		// It outlives the socket.
		require.NoError(t, s.Disconnect())
		require.Equal(t, want, s.Handshake())
	})

	// The sockets of a session share the request and nothing else.
	t.Run("auth of each namespace", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		f.namespace("/b")
		p := f.dial(nil)
		a := f.connect(p, "/")
		p.send(`0/b,{"b":[1]}`)
		ackedID(t, "0/b,", p.next())
		b := f.socket(a.ses, "/b")
		require.Nil(t, a.Handshake().Auth)
		got := b.Handshake().Auth
		require.Equal(t, `{"b":[1]}`, string(got))
		got[0] = 'X'
		require.Equal(t, `{"b":[1]}`, string(b.Handshake().Auth))
		require.Equal(t, a.Handshake().Address, b.Handshake().Address)
		require.False(t, b.Handshake().Time.Before(a.Handshake().Time))
	})

	t.Run("TLS", func(t *testing.T) {
		_, n := quietServer(t, Options{})
		s := shaken(t, n, engineio.HandshakeRequest{TLS: &tls.ConnectionState{}}, "")
		require.True(t, s.Handshake().Secure)
		require.Equal(t, http.Header{}, s.Handshake().Headers, "no Host in HTTP/1.0")
		_, h := snapshot(t, s)
		require.Equal(t, true, h["secure"])
	})

	for name, s := range map[string]*Socket{"nil": nil, "zero": {}} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, Handshake{}, s.Handshake())
			require.Nil(t, s.RemoteHeader())
			require.Equal(t, url.URL{}, s.URL())
			require.Nil(t, s.RemoteAddr())
			require.Nil(t, s.LocalAddr())
		})
	}
}

func TestSnapshot(t *testing.T) {
	// The names and the value forms of Node's fetchSockets.
	t.Run("handshake", func(t *testing.T) {
		_, n := quietServer(t, Options{})
		s := shaken(t, n, engineio.HandshakeRequest{
			URL:  parseURL(t, "/socket.io/?EIO=4&k=1&k=2&k=3&sp=a+b%26&token=t&empty"),
			Host: "example.test:80", RemoteAddr: "[2001:db8::1]:4000",
			Header: http.Header{
				"Authorization": {"a"}, "COOKIE": {"b"}, "Proxy-Authorization": {"c"}, "Cookie": {"d", "e"},
				"Set-Cookie": {"x=1", "y=2"}, "X-Api-Key": {"key"}, "X-Many": {"1", "", "2"}, "Empty": {""},
				"User-Agent": {"first", "second"}, "Referer": {"r1", "r2"}, "Origin": {"http://page.test"}, "None": nil,
			},
		}, `{"token":"auth"}`)
		r, h := snapshot(t, s)
		require.Nil(t, r.Data)
		require.Equal(t, []Room{s.ID()}, r.Rooms)
		created := s.Handshake().Time
		text := h["time"].(string)
		require.Regexp(t, `^[A-Z][a-z]{2} [A-Z][a-z]{2} \d{2} \d{4} \d{2}:\d{2}:\d{2} GMT[+-]\d{4} \([^()]+\)$`, text)
		parsed, err := time.Parse("Mon Jan 02 2006 15:04:05 GMT-0700", text[:strings.IndexByte(text, '(')-1])
		require.NoError(t, err)
		require.Equal(t, created.Unix(), parsed.Unix())
		issued, err := h["issued"].(json.Number).Int64()
		require.NoError(t, err)
		require.Equal(t, created.UnixMilli(), issued)
		delete(h, "time")
		delete(h, "issued")
		require.Equal(t, map[string]any{
			"headers": map[string]any{
				"host": "example.test:80", "set-cookie": []any{"x=1", "y=2"}, "x-api-key": "key", "x-many": "1, , 2",
				"empty": "", "user-agent": "first", "referer": "r1", "origin": "http://page.test",
			},
			"address": "2001:db8::1", "xdomain": true, "secure": false,
			"url":   "/socket.io/?EIO=4&k=1&k=2&k=3&sp=a+b%26&token=t&empty",
			"query": map[string]any{"EIO": "4", "k": "3", "sp": "a b&", "token": "t", "empty": ""},
		}, h)
	})

	t.Run("cookies are joined", func(t *testing.T) {
		require.Equal(t, map[string]any{"cookie": "a=1; b=2"}, remoteHeaders(http.Header{"Cookie": {"a=1", "b=2"}}))
	})

	t.Run("address without a port", func(t *testing.T) {
		require.Equal(t, "@", decoded(t, encodeHandshake(Handshake{Address: "@"}))["address"])
	})

	t.Run("time is that of the local zone", func(t *testing.T) {
		at := time.Date(2026, 1, 2, 3, 4, 5, 6e6, time.FixedZone("X", 3600))
		require.Equal(t, at.Local().Format("Mon Jan 02 2006 15:04:05 GMT-0700 (MST)"), decoded(t, encodeHandshake(Handshake{Time: at}))["time"])
	})

	// The caller owns the result.
	t.Run("owned", func(t *testing.T) {
		_, n := quietServer(t, Options{})
		s := shaken(t, n, engineio.HandshakeRequest{RemoteAddr: "192.0.2.1:1"}, "")
		SetData(s, "data")
		want, _ := snapshot(t, s)
		got, _ := snapshot(t, s)
		got.Rooms[0] = "changed"
		clear(got.Handshake)
		clear(got.Data)
		again, _ := snapshot(t, s)
		require.Equal(t, want, again)
	})

	// Two callers ask for the first RemoteSocket at the same time.
	t.Run("at the same time", func(t *testing.T) {
		_, n := quietServer(t, Options{})
		s := shaken(t, n, engineio.HandshakeRequest{RemoteAddr: "192.0.2.1:1"}, "")
		got := make(chan RemoteSocket, 8)
		for range cap(got) {
			go func() {
				r, _ := n.LocalSockets().Snapshot(s.ID())
				got <- r
			}()
		}
		first := receive(t, got)
		require.NotEmpty(t, first.Handshake)
		for range cap(got) - 1 {
			require.Equal(t, first, receive(t, got))
		}
	})
}
