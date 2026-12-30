package engineio

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func newDisabledServer() *Server {
	return NewServer(&Options{Logger: slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))})
}

var errRejected = errors.New("rejected")

// TestInstanceLoggerDisabledNoAlloc: the record of a rejected request costs no allocation while
// its level is off.
func TestInstanceLoggerDisabledNoAlloc(t *testing.T) {
	s, r := newDisabledServer(), httptest.NewRequest(http.MethodGet, "/?transport=polling", nil)
	require.Zero(t, testing.AllocsPerRun(100, func() { s.refuse(nil, r, RejectChecker, errRejected) }))
}

// BenchmarkLogDisabled measures the record of a rejected request with its level off.
func BenchmarkLogDisabled(b *testing.B) {
	s, r := newDisabledServer(), httptest.NewRequest(http.MethodGet, "/?transport=polling", nil)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s.refuse(nil, r, RejectChecker, errRejected)
	}
}
