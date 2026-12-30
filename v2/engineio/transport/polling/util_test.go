package polling

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCheckContentType(t *testing.T) {
	at := assert.New(t)

	tests := []struct {
		mime string
		ok   bool
	}{
		{"text/plain; charset=utf-8", true},
		{"text/plain;charset=UTF-8", true},

		// v3 carried binary payloads in this type; v4 polling has no such body.
		{"application/octet-stream", false},
		{"text/plain;charset=gbk", false},
		{"text/plain charset=U;TF-8", false},
		{"text/html", false},
		{"", false},
	}

	for _, test := range tests {
		at.Equal(test.ok, checkContentType(test.mime) == nil, test.mime)
	}
}

// TestCheckPostType: as on the Node server, a POST may have any content type but that of the
// binary payloads of v3.
func TestCheckPostType(t *testing.T) {
	for _, m := range []string{"", "text/plain", "text/plain;charset=UTF-8", "text/plain; charset=latin1", "text/html", "text/plain charset=U;TF-8", "application/octet-streams"} {
		assert.NoError(t, checkPostType(m), m)
	}
	for _, m := range []string{"application/octet-stream", "Application/Octet-Stream", "application/octet-stream; charset=utf-8"} {
		assert.Error(t, checkPostType(m), m)
	}
}
