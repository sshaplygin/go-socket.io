package lab

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAdmissionLimitIsPerClientBehindProxy(t *testing.T) {
	c := DefaultConfig()
	c.MaxClients = 1000
	s := NewServer(c, nil, []string{"realtime.test"}, "")
	if err := s.TrustProxies([]string{"10.0.0.0/8"}); err != nil {
		t.Fatal(err)
	}
	go s.IO.Serve()
	defer s.IO.Close()
	handshake := func(client string) int {
		r := httptest.NewRequest("GET", "/socket.io/?EIO=3&transport=polling", nil)
		r.Host = "realtime.test"
		r.RemoteAddr = "10.0.0.2:4000"
		r.Header.Set("X-Forwarded-For", client)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w.Code
	}
	for i := 0; i < 60; i++ {
		if code := handshake("203.0.113.7"); code != http.StatusOK {
			t.Fatalf("handshake %d from the first client: %d", i+1, code)
		}
	}
	if code := handshake("203.0.113.7"); code != http.StatusTooManyRequests {
		t.Fatalf("61st handshake from one client: %d, want 429", code)
	}
	if code := handshake("198.51.100.1"); code != http.StatusOK {
		t.Fatalf("another client behind the same proxy was refused: %d", code)
	}
}
