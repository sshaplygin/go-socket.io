package socketio

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
)

// TestRequestBodyTimeout: the limit of a POST body is an option of Options.Engine, and of the polling
// transport in it.
func TestRequestBodyTimeout(t *testing.T) {
	for name, engine := range map[string]engineio.Options{
		"Engine":    {RequestBodyTimeout: 50 * time.Millisecond},
		"transport": {Transports: []transport.Transport{&polling.Transport{RequestBodyTimeout: 50 * time.Millisecond}}},
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, Options{Engine: engine})
			resp, err := http.Get(f.url + "?EIO=4&transport=polling")
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			var open struct{ SID string }
			require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(string(body), "0")), &open))

			u, err := url.Parse(f.url)
			require.NoError(t, err)
			c, err := net.Dial("tcp", u.Host)
			require.NoError(t, err)
			defer func() { _ = c.Close() }()
			require.NoError(t, c.SetDeadline(time.Now().Add(waitFor))) // the heartbeat ends the request after 80 s
			_, err = fmt.Fprintf(c, "POST %s?EIO=4&transport=polling&sid=%s HTTP/1.1\r\nHost: x\r\nContent-Length: 50\r\n\r\n4", u.Path, open.SID)
			require.NoError(t, err)
			r := bufio.NewReader(c)
			resp, err = http.ReadResponse(r, nil)
			require.NoError(t, err)
			require.Equal(t, http.StatusRequestTimeout, resp.StatusCode)
			_, err = io.Copy(io.Discard, r)
			require.NoError(t, err, "the server ends the connection")
		})
	}

	_, err := NewServer(Options{Engine: engineio.Options{RequestBodyTimeout: -1}})
	require.ErrorContains(t, err, "negative RequestBodyTimeout")
}
