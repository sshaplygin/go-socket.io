package socketio

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// TestMemoryAdapterWrapped has a factory of the application that registers middleware and OnRaw
// and returns the result of MemoryAdapter.
func TestMemoryAdapterWrapped(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
			err := n.Use(func(_ context.Context, s *Socket, auth json.RawMessage) error {
				if string(auth) != `{"token":"t"}` {
					return errInvalidCredentials
				}
				return s.Join("members")
			})
			if err != nil {
				return nil, err
			}
			err = n.OnRaw(func(ctx context.Context, _ *Socket, e RawEvent) error {
				_, err := news.EmitTo(ctx, n.To("members"), e.Name)
				return err
			})
			if err != nil {
				return nil, err
			}
			return MemoryAdapter(ctx, n)
		}})
		n := f.namespace("/")
		p := f.dial(tr)
		p.send("0")
		require.Equal(t, `4{"message":"invalid credentials"}`, p.next())
		p.send(`0{"token":"t"}`)
		id := ackedID(t, "0", p.next())
		p.send(`2["hello"]`)
		require.Equal(t, `2["news","hello"]`, p.next())
		ids, err := n.Sockets(bg, "members")
		require.NoError(t, err)
		require.Equal(t, []SocketID{id}, ids)
	})
}
