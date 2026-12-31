package migrate

import (
	"path"
	"strings"
)

const (
	v1Module = "github.com/sshaplygin/go-socket.io"
	v2Module = v1Module + "/v2"
	upstream = "github.com/googollee/go-socket.io"
)

// v1Packages are the packages of v1, relative to its module, with true for the ones whose v2
// counterpart has the declarations that this tool rewrites or keeps. An import of another one
// stays as it is.
var v1Packages = map[string]bool{
	"":                             true,
	"adapter":                      false,
	"adapter/redis":                false,
	"client":                       true,
	"engineio":                     true,
	"engineio/client":              false,
	"engineio/parser":              false,
	"engineio/transport":           true,
	"engineio/transport/browser":   false,
	"engineio/transport/polling":   true,
	"engineio/transport/websocket": true,
	"logger":                       true,
	"parser":                       false,
}

// v1Package returns the path of a v1 package relative to its module, with "socketio" for the
// root package, whose name that is.
func v1Package(path string) (string, bool) {
	rel, ok := strings.CutPrefix(path, v1Module)
	if !ok || rel != "" && rel[0] != '/' {
		return "", false
	}
	rel = strings.TrimPrefix(rel, "/")
	if _, ok := v1Packages[rel]; !ok {
		return "", false
	}
	if rel == "" {
		return "socketio", true
	}
	return rel, true
}

// qualifier returns the name that the tables use for a v1 package. Two of them are called client.
func qualifier(rel string) string {
	if rel == "engineio/client" {
		return "engineclient"
	}
	return path.Base(rel)
}

// embedded starts the name of a v1 method that an interface of the application embeds.
const embedded = "socketio.embedded."

// left reports whether a declaration belongs to a v1 package whose import stays as it is.
func left(name string) bool {
	switch name[:strings.Index(name, ".")] {
	case "adapter", "browser", "engineclient", "parser", "redis":
		return true
	}
	return false
}

// rewritten reports whether the import of a v1 package becomes one of v2.
func rewritten(path string) bool {
	rel, ok := strings.CutPrefix(path, v1Module)
	return ok && v1Packages[strings.TrimPrefix(rel, "/")]
}

func isUpstream(path string) bool {
	return path == upstream || strings.HasPrefix(path, upstream+"/")
}

// kept are the v1 declarations that v2 has under the same name and with the same meaning, as
// package.Name or package.Type.Name. A name ending in .* stands for the members of a type.
var kept = set(
	"socketio.Conn.Close", "socketio.Conn.Connected", "socketio.Conn.Handshake",
	"socketio.Conn.LocalAddr", "socketio.Conn.RemoteAddr", "socketio.Conn.RemoteHeader", "socketio.Conn.URL",
	"socketio.Handshake", "socketio.Handshake.*",
	"socketio.Server", "socketio.Server.Count", "socketio.Server.ServeHTTP",
	"socketio.ServerNamespace.Name",

	"transport.ErrInvalidFrame", "transport.Transport", "transport.Transport.*",

	"polling.Addr", "polling.Addr.*", "polling.Default",
	"polling.Transport", "polling.Transport.Accept", "polling.Transport.CheckOrigin",
	"polling.Transport.Client", "polling.Transport.Dial", "polling.Transport.Name",

	"websocket.Default", "websocket.DialError", "websocket.DialError.*",
	"websocket.Transport", "websocket.Transport.Accept", "websocket.Transport.CheckOrigin",
	"websocket.Transport.Dial", "websocket.Transport.HandshakeTimeout", "websocket.Transport.Name",
	"websocket.Transport.NetDial", "websocket.Transport.Proxy", "websocket.Transport.ReadBufferSize",
	"websocket.Transport.Subprotocols", "websocket.Transport.TLSClientConfig", "websocket.Transport.WriteBufferSize",

	"logger.EnvLevel", "logger.Level", "logger.LevelTrace", "logger.LevelUnset", "logger.Log",
	"logger.ReplaceAttr", "logger.Wrap",

	"client.Client", "client.Client.Close", "client.Client.OnReconnect", "client.Client.OnReconnectAttempt",
	"client.Client.OnReconnectError", "client.Client.OnReconnectFailed",
	"client.ErrConnectTimeout", "client.ErrEmptyAddr", "client.New", "client.Option",
	"client.Socket", "client.Socket.Connected",
	"client.WithCloseTimeout", "client.WithHeader", "client.WithLogger", "client.WithMaxMessageSize",
	"client.WithPath", "client.WithQuery", "client.WithRandomizationFactor", "client.WithReconnection",
	"client.WithReconnectionAttempts", "client.WithReconnectionDelay", "client.WithReconnectionDelayMax",
	"client.WithTimeout", "client.WithTransports", "client.WithWriteBufferSize",
)

func isKept(name string) bool {
	return kept[name] || kept[name[:strings.LastIndex(name, ".")]+".*"]
}

// reused are the v1 declarations that are not kept although v2 has the name: the meaning, the
// signature or the rule that rewrites it differs. The tool must not leave the name in place, as
// the code could build with it.
var reused = set(
	"socketio.AckEvent", "socketio.AckEvent.EmitWithAck", "socketio.AckEvent.Handle",
	"socketio.AckEvent.HandleClient", "socketio.AckEvent.Name",
	"socketio.ClientRegistration", "socketio.ClientRegistration.RegisterEvent",
	"socketio.Conn.Context", "socketio.Conn.Disconnect", "socketio.Conn.ID", "socketio.Conn.Join",
	"socketio.Conn.Leave", "socketio.Conn.LeaveAll", "socketio.Conn.Rooms", "socketio.Conn.To", "socketio.Conn.Volatile",
	"socketio.Emitter.Except", "socketio.Emitter.Local", "socketio.Emitter.Volatile",
	"socketio.Endpoint",
	"socketio.ErrAckTimeout", "socketio.ErrSocketClosed", "socketio.ErrWriteBufferFull",
	"socketio.Event", "socketio.Event.Emit", "socketio.Event.EmitTo", "socketio.Event.Handle",
	"socketio.Event.HandleClient", "socketio.Event.Name",
	"socketio.Namespace", "socketio.Namespace.To", "socketio.Namespace.Use",
	"socketio.NewAckEvent", "socketio.NewEvent", "socketio.NewServer",
	"socketio.Server.Close",
	"socketio.ServerNamespace.OnConnect", "socketio.ServerNamespace.OnDisconnect",
	"socketio.ServerNamespace.OnError", "socketio.ServerNamespace.Sockets",
	"socketio.ServerNamespace.To", "socketio.ServerNamespace.Use",

	"engineio.CheckerFunc", "engineio.CloseReason",
	"engineio.Conn", "engineio.Conn.Close", "engineio.Conn.Context", "engineio.Conn.ID",
	"engineio.Conn.LocalAddr", "engineio.Conn.NextReader", "engineio.Conn.NextWriter",
	"engineio.Conn.RemoteAddr", "engineio.Conn.RemoteHeader", "engineio.Conn.SetContext", "engineio.Conn.URL",
	"engineio.ConnInitorFunc", "engineio.Hooks", "engineio.NewServer",
	"engineio.Server", "engineio.Server.Accept", "engineio.Server.Addr", "engineio.Server.Close",
	"engineio.Server.Count", "engineio.Server.Remove", "engineio.Server.ServeHTTP",

	"transport.Conn", "transport.Conn.Close", "transport.Conn.LocalAddr", "transport.Conn.NextReader",
	"transport.Conn.NextWriter", "transport.Conn.RemoteAddr", "transport.Conn.RemoteHeader",
	"transport.Conn.SetReadDeadline", "transport.Conn.SetWriteDeadline", "transport.Conn.URL",
	"transport.FrameReader", "transport.FrameReader.NextReader",
	"transport.FrameWriter", "transport.FrameWriter.NextWriter",
	"transport.Manager", "transport.Manager.Get", "transport.Manager.UpgradeFrom", "transport.NewManager",

	"client.Client.Connect", "client.Client.OnConnect", "client.Client.OnDisconnect", "client.Client.OnError",
	"client.Client.RegisterEvent", "client.Client.RequestAck", "client.Client.Socket",
	"client.Conn.Close", "client.Conn.Connected", "client.Conn.ID", "client.Conn.Volatile",
	"client.Socket.Connect", "client.Socket.ID", "client.Socket.OnConnect", "client.Socket.OnDisconnect",
	"client.Socket.OnError", "client.Socket.RegisterEvent", "client.Socket.RequestAck",
)

// renamed are the v1 types that v2 has under another name.
var renamed = map[string]string{
	"socketio.Conn":            "Socket",
	"socketio.Emitter":         "BroadcastOperator",
	"socketio.ServerNamespace": "Namespace",
	"client.Conn":              "Client",
}

func set(names ...string) map[string]bool {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}
