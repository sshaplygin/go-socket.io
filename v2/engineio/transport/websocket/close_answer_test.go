package websocket

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/stretchr/testify/require"
)

// TestCloseFrameAnswer: a close frame of the peer is answered with one close frame, which a client
// masks. A valid status, those that IANA has registered since RFC 6455 (1012 to 1014) included, is
// echoed, and the peer has ended the connection. Any other status, also one above 4999, is a violation
// of the peer: the answer has status 1002.
func TestCloseFrameAnswer(t *testing.T) {
	for _, tc := range []struct {
		status ws.StatusCode
		valid  bool
	}{
		{999, false},
		{1000, true},
		{1005, false}, // may not be in a frame
		{1011, true},
		{1012, true},
		{1013, true},
		{1014, true},
		{1015, false}, // may not be in a frame
		{1016, false},
		{2999, false},
		{3000, true},
		{4999, true},
		{5000, false},
		{65535, false},
	} {
		for _, clientSide := range []bool{false, true} {
			t.Run(fmt.Sprintf("status %d, client %v", tc.status, clientSide), func(t *testing.T) {
				in := peerFrames(!clientSide, ws.NewCloseFrame(ws.NewCloseFrameBody(tc.status, "")))
				raw := &recordingConn{sourceConn: sourceConn{src: bytes.NewReader(in)}}
				c := defaultConn(t, raw, clientSide)
				_, _, _, err := c.NextReader()
				require.Equal(t, tc.valid, c.PeerClosed())
				want := ws.StatusProtocolError
				if tc.valid {
					want = tc.status
					var closed wsutil.ClosedError
					require.ErrorAs(t, err, &closed)
					require.Equal(t, tc.status, closed.Code)
				} else {
					var violation ws.ProtocolError
					require.ErrorAs(t, err, &violation)
				}

				answer, err := readFrame(&raw.written)
				require.NoError(t, err)
				require.Equal(t, ws.OpClose, answer.Header.OpCode)
				require.Equal(t, clientSide, answer.Header.Masked)
				if clientSide {
					answer = ws.UnmaskFrameInPlace(answer)
				}
				status, reason := ws.ParseCloseFrameData(answer.Payload)
				require.Equal(t, want, status)
				require.Equal(t, tc.valid, reason == "", "reason %q", reason)
				require.Zero(t, raw.written.Len(), "bytes after the close frame")
			})
		}
	}
}
