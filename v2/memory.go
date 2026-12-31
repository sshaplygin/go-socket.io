package socketio

import "context"

// MemoryAdapter is the AdapterFactory that a nil Options.Adapter selects: its adapter reaches
// the sockets of this server only. A factory of the application that only registers callbacks on
// the namespace, or that wraps the adapter, calls it for the adapter itself:
//
//	func(ctx context.Context, nsp *socketio.Namespace) (socketio.Adapter, error) {
//		if err := nsp.Use(authenticate); err != nil {
//			return nil, err
//		}
//		return socketio.MemoryAdapter(ctx, nsp)
//	}
//
// It returns an error only for a namespace that no server creates.
func MemoryAdapter(ctx context.Context, nsp *Namespace) (Adapter, error) {
	return memoryAdapterFactory(ctx, nsp)
}
