package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

const allowed = "http://localhost:3000"

func request(t *testing.T, method, url, origin, body string, header map[string]string) (*http.Response, string) {
	t.Helper()
	r, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range header {
		r.Header.Set(name, value)
	}
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusSwitchingProtocols {
		return resp, ""
	}
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(answer)
}

// TestOrigins has the requests of a page of each origin: a session over polling with the preflight that a
// client with extraHeaders causes, and a websocket.
func TestOrigins(t *testing.T) {
	gin.SetMode(gin.TestMode)
	srv, handler, err := newServer(t.Context(), allowed)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(handler)
	t.Cleanup(func() {
		// Not Shutdown, which would wait until somebody polls for what is queued.
		if err := srv.Close(); err != nil {
			t.Error(err)
		}
		ts.Close()
	})
	sid := regexp.MustCompile(`"sid":"([^"]+)"`)

	for _, tc := range []struct {
		name, origin string
		ok           bool
	}{
		{"configured origin", allowed, true},
		{"origin of the server", ts.URL, true},
		{"other origin", "http://other.example", false},
		{"origin that starts with the configured one", allowed + ".other.example", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cors := func(step string, resp *http.Response) {
				t.Helper()
				origin, credentials := "", ""
				if tc.ok {
					origin, credentials = tc.origin, "true"
				}
				if got := resp.Header.Get("Access-Control-Allow-Origin"); got != origin {
					t.Errorf("%s: Access-Control-Allow-Origin %q, want %q", step, got, origin)
				}
				if got := resp.Header.Get("Access-Control-Allow-Credentials"); got != credentials {
					t.Errorf("%s: Access-Control-Allow-Credentials %q, want %q", step, got, credentials)
				}
			}
			endpoint := ts.URL + "/socket.io/?EIO=4&transport="

			resp, body := request(t, http.MethodOptions, endpoint+"polling", tc.origin, "", map[string]string{
				"Access-Control-Request-Method": "GET", "Access-Control-Request-Headers": "x-token",
			})
			cors("preflight", resp)
			if tc.ok && resp.StatusCode/100 != 2 {
				t.Errorf("preflight: HTTP %d %s", resp.StatusCode, body)
			}

			resp, body = request(t, http.MethodGet, endpoint+"polling", tc.origin, "", nil)
			cors("handshake", resp)
			if m := sid.FindStringSubmatch(body); m != nil {
				resp, body = request(t, http.MethodPost, endpoint+"polling&sid="+m[1], tc.origin, "40", nil)
				cors("POST", resp)
				if resp.StatusCode != http.StatusOK || body != "ok" {
					t.Errorf("POST: HTTP %d %s", resp.StatusCode, body)
				}
			} else if tc.ok {
				t.Errorf("handshake: HTTP %d %s", resp.StatusCode, body)
			}

			resp, body = request(t, http.MethodGet, endpoint+"websocket", tc.origin, "", map[string]string{
				"Connection": "Upgrade", "Upgrade": "websocket",
				"Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
			})
			want := http.StatusForbidden
			if tc.ok {
				want = http.StatusSwitchingProtocols
			}
			if resp.StatusCode != want {
				t.Errorf("websocket: HTTP %d %s, want %d", resp.StatusCode, body, want)
			}
		})
	}

	// A client that is no browser sends no origin.
	if resp, body := request(t, http.MethodGet, ts.URL+"/socket.io/?EIO=4&transport=polling", "", "", nil); resp.StatusCode != http.StatusOK {
		t.Errorf("without an origin: HTTP %d %s", resp.StatusCode, body)
	}
}
