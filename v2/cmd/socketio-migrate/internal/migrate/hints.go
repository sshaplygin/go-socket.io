package migrate

import "strings"

const (
	manualAnchor    = "manual"
	mappingAnchor   = "mapping"
	upstreamAnchor  = "upstream"
	connectAnchor   = "javascript-client"
	wireAnchor      = "wire-upgrade"
	droppedAnchor   = "features-not-carried"
	panicsAnchor    = "panics"
	otherAnchor     = "everything-else"
	countsAnchor    = "counts"
	corsAnchor      = "cors"
	descriptorsHint = "the descriptors of v2 take a *socketio.Namespace and a *socketio.Socket, and EmitTo has one more result"
)

// A hint says what to write in place of a v1 declaration of category C.
type hint struct{ text, anchor string }

// hints are those by the name of the declaration, as in the tables of declarations.go, or by that of
// its type with .* for the members that have none of their own.
var hints = map[string]hint{
	"socketio.AckFunc":                         {"return the value of the acknowledgement, or use Namespace.OnRaw with RawEvent.Ack to answer after the return", eventsAnchor},
	"socketio.Conn.Compress":                   {"v2 has no compression of one message", droppedAnchor},
	"socketio.Conn.Emit":                       {emitHint, eventsAnchor},
	"socketio.Conn.EmitWithOptions":            {"use a descriptor, with To, Except and Volatile for the options", eventsAnchor},
	"socketio.Conn.EngineConn":                 {"use ConnInitor or Hooks of engineio.Options, or close the connection with Socket.Close", connAnchor},
	"socketio.Conn.Namespace":                  {"the namespace is known in a handler only: keep the *socketio.Namespace and use its Name", connAnchor},
	"socketio.Conn.Request":                    {"use Handshake, RemoteHeader or URL of the socket", connAnchor},
	"socketio.Conn.Send":                       {emitHint, eventsAnchor},
	"socketio.Conn.Use":                        {"v2 has no middleware for events: do the check in the handlers", droppedAnchor},
	"socketio.Emitter.Compress":                {"v2 has no compression of one message", droppedAnchor},
	"socketio.Emitter.Emit":                    {emitHint, eventsAnchor},
	"socketio.Emitter.Except":                  {"an emit to one socket has no rooms: use Socket.To", roomsAnchor},
	"socketio.Emitter.Send":                    {emitHint, eventsAnchor},
	"socketio.Emitter.To":                      {"an emit to one socket has no rooms: use Socket.To", roomsAnchor},
	"socketio.Namespace.*":                     {"use *socketio.Socket, or an interface of your own", connAnchor},
	"socketio.PanicError":                      {"v2 does not recover a panic of a handler: recover in the handler", panicsAnchor},
	"socketio.PanicError.*":                    {"v2 does not recover a panic of a handler: recover in the handler", panicsAnchor},
	"socketio.RemoteError":                     {"use socketio.AckError", acksAnchor},
	"socketio.RemoteError.*":                   {"use socketio.AckError", acksAnchor},
	"socketio.ErrAckTimeout":                   {"the caller of the emit gets it in v2", otherAnchor},
	"socketio.ErrBroadcastAck":                 {"EmitWithAck takes one socket", acksAnchor},
	"socketio.ErrDuplicateEvent":               {"the second Handle of an event returns an error without an exported value", otherAnchor},
	"socketio.ErrInvalidAck":                   {"the call returns an error without an exported value", otherAnchor},
	"socketio.ErrInvalidEventName":             {"the call returns an error without an exported value", otherAnchor},
	"socketio.ErrInvalidPayload":               {"the call returns an error without an exported value", otherAnchor},
	"socketio.ErrSocketClosed":                 {"the caller of the emit gets it in v2", otherAnchor},
	"socketio.ErrUnsupportedEndpoint":          {"the call returns an error without an exported value", otherAnchor},
	"socketio.ErrWriteBufferFull":              {"the caller of the emit gets it in v2, not OnError", otherAnchor},
	"socketio.AckEvent":                        {descriptorsHint, eventsAnchor},
	"socketio.AckEvent.*":                      {descriptorsHint, eventsAnchor},
	"socketio.Endpoint":                        {descriptorsHint, eventsAnchor},
	"socketio.Event":                           {descriptorsHint, eventsAnchor},
	"socketio.Event.*":                         {descriptorsHint, eventsAnchor},
	"socketio.NewAckEvent":                     {descriptorsHint, eventsAnchor},
	"socketio.NewEvent":                        {descriptorsHint, eventsAnchor},
	"socketio.Option":                          {"build a socketio.Options", optionsAnchor},
	"socketio.WithAdapter":                     {"set Adapter of socketio.Options to a factory", optionsAnchor},
	"socketio.Server.BroadcastToNamespace":     {emitHint, eventsAnchor},
	"socketio.Server.BroadcastToRoom":          {emitHint, eventsAnchor},
	"socketio.Server.ClearRoom":                {"use SocketsLeave of Namespace.Commands", roomsAnchor},
	"socketio.Server.Engine":                   {"use engineio.Options and its Hooks", otherAnchor},
	"socketio.Server.ForEach":                  {"use Namespace.Sockets for the IDs or Server.Snapshot for the sockets", roomsAnchor},
	"socketio.Server.JoinRoom":                 {"use Join of the socket", roomsAnchor},
	"socketio.Server.LeaveAllRooms":            {"use LeaveAll of the socket", roomsAnchor},
	"socketio.Server.LeaveRoom":                {"use Leave of the socket", roomsAnchor},
	"socketio.Server.OfFunc":                   {"use Server.NamespaceFunc and move the registrations into Setup", namespacesAnchor},
	"socketio.Server.OnConnect":                {callbackHint, callbacksAnchor},
	"socketio.Server.OnDisconnect":             {callbackHint, callbacksAnchor},
	"socketio.Server.OnError":                  {callbackHint, callbacksAnchor},
	"socketio.Server.OnEvent":                  {handlerHint, eventsAnchor},
	"socketio.Server.Remove":                   {"use Close of the socket", otherAnchor},
	"socketio.Server.Rooms":                    {"use Server.Snapshot, whose sockets have their rooms", roomsAnchor},
	"socketio.Server.SetAdapter":               {"set Adapter of socketio.Options to a factory", optionsAnchor},
	"socketio.Server.Use":                      {callbackHint, callbacksAnchor},
	"socketio.ServerNamespace.Adapter":         {"use Commands, Sockets or RoomLen of the namespace", otherAnchor},
	"socketio.ServerNamespace.Compress":        {"v2 has no compression of one message", droppedAnchor},
	"socketio.ServerNamespace.Emit":            {emitHint, eventsAnchor},
	"socketio.ServerNamespace.Off":             {listenerHint, droppedAnchor},
	"socketio.ServerNamespace.On":              {listenerHint, droppedAnchor},
	"socketio.ServerNamespace.Once":            {listenerHint, droppedAnchor},
	"socketio.ServerNamespace.OnConnect":       {callbackHint, callbacksAnchor},
	"socketio.ServerNamespace.OnDisconnect":    {callbackHint, callbacksAnchor},
	"socketio.ServerNamespace.OnError":         {callbackHint, callbacksAnchor},
	"socketio.ServerNamespace.OnEvent":         {handlerHint, eventsAnchor},
	"socketio.ServerNamespace.Send":            {emitHint, eventsAnchor},
	"socketio.ServerNamespace.Socket":          {"send with To and the ID, or keep the *socketio.Socket from OnConnect to OnDisconnect", roomsAnchor},
	"socketio.ServerNamespace.SocketIDs":       {"use Sockets, which takes a context", roomsAnchor},
	"socketio.ServerNamespace.Sockets":         {"Sockets of v2 returns the IDs, and Server.Snapshot has the sockets", roomsAnchor},
	"socketio.ServerNamespace.Use":             {callbackHint, callbacksAnchor},
	"engineio.CloseError":                      {"use the reason of OnDisconnect", otherAnchor},
	"engineio.CloseError.*":                    {"use the reason of OnDisconnect", otherAnchor},
	"engineio.Hooks":                           {"the hooks of v2 are others", optionsAnchor},
	"engineio.Hooks.*":                         {"the hooks of v2 are others", optionsAnchor},
	"engineio.Option":                          {"build an engineio.Options", optionsAnchor},
	"engineio.ReasonForcedClose":               {reasonHint, otherAnchor},
	"engineio.ReasonPingTimeout":               {reasonHint, otherAnchor},
	"engineio.ReasonServerShutdown":            {reasonHint, otherAnchor},
	"engineio.ReasonTransportClose":            {reasonHint, otherAnchor},
	"engineio.ReasonTransportError":            {reasonHint, otherAnchor},
	"engineio.Server.Count":                    {"use Count of the *socketio.Server", countsAnchor},
	"engineio.WithCompressionThreshold":        {"v2 does not compress", droppedAnchor},
	"engineio.WithConnInitor":                  {"set ConnInitor of engineio.Options, a function with another signature", optionsAnchor},
	"engineio.WithCookie":                      {"v2 sets no cookie", droppedAnchor},
	"engineio.WithCookieEnabled":               {"v2 sets no cookie", droppedAnchor},
	"engineio.WithCORS":                        {"set CheckOrigin of the transports for the value true, and remove the option for false", corsAnchor},
	"engineio.WithHTTPCompression":             {"v2 does not compress", droppedAnchor},
	"engineio.WithHooks":                       {"set Hooks of engineio.Options, other functions", optionsAnchor},
	"engineio.WithPerMessageDeflate":           {"v2 does not compress", droppedAnchor},
	"engineio.WithRequestChecker":              {"set RequestChecker of engineio.Options, a function with another signature", optionsAnchor},
	"engineio.WithSessionIDGenerator":          {"set SessionIDGenerator of engineio.Options, a function with another signature", optionsAnchor},
	"engineio.WithUpgrades":                    {"leave one transport in Transports to have no upgrade", droppedAnchor},
	"polling.Transport.Compression":            {"v2 does not compress", droppedAnchor},
	"polling.Transport.CompressionThreshold":   {"v2 does not compress", droppedAnchor},
	"polling.Transport.Cookie":                 {"v2 sets no cookie", droppedAnchor},
	"websocket.Transport.CompressionThreshold": {"v2 does not compress", droppedAnchor},
	"websocket.Transport.EnableCompression":    {"v2 does not compress", droppedAnchor},

	"client.AckFunc":                {"return the value of the acknowledgement, or use RegisterEvent with RawEvent.Ack to answer after the return", clientAnchor},
	"client.Client.Emit":            {emitHint, clientAnchor},
	"client.Client.OnConnect":       {callbackHint, clientAnchor},
	"client.Client.OnDisconnect":    {callbackHint, clientAnchor},
	"client.Client.OnError":         {callbackHint, clientAnchor},
	"client.Client.OnEvent":         {handlerHint, clientAnchor},
	"client.Client.OnPing":          {"v2 has no callback for the heartbeat", droppedAnchor},
	"client.Client.OnPong":          {"v2 has no callback for the heartbeat", droppedAnchor},
	"client.Client.RegisterEvent":   {descriptorsHint, eventsAnchor},
	"client.Client.RequestAck":      {descriptorsHint, eventsAnchor},
	"client.Client.SendEvent":       {descriptorsHint, eventsAnchor},
	"client.Client.Socket":          {"a namespace has no query: give the credentials to SetAuth of the socket", clientAnchor},
	"client.Conn.Close":             {"a socket has Disconnect for its namespace, and the client has Close for all", clientAnchor},
	"client.Conn.Compress":          {"v2 has no compression of one message", droppedAnchor},
	"client.Conn.Context":           {dataHint, clientAnchor},
	"client.Conn.Disconnect":        {"use Client.Close, or Disconnect of the socket of the namespace", clientAnchor},
	"client.Conn.Emit":              {emitHint, clientAnchor},
	"client.Conn.LocalAddr":         {addressHint, clientAnchor},
	"client.Conn.Namespace":         {"a socket has Name; the client has the namespace of its address", clientAnchor},
	"client.Conn.RemoteAddr":        {addressHint, clientAnchor},
	"client.Conn.RemoteHeader":      {addressHint, clientAnchor},
	"client.Conn.Send":              {emitHint, clientAnchor},
	"client.Conn.SetContext":        {dataHint, clientAnchor},
	"client.Conn.URL":               {addressHint, clientAnchor},
	"client.Emitter":                {"use socketio.Endpoint", clientAnchor},
	"client.Emitter.Compress":       {"v2 has no compression of one message", droppedAnchor},
	"client.Emitter.Emit":           {emitHint, clientAnchor},
	"client.Emitter.Send":           {emitHint, clientAnchor},
	"client.Emitter.Volatile":       {"Volatile of the client is an Endpoint already", clientAnchor},
	"client.ErrRootNamespaceRejoin": {"Connect of v2 joins the root namespace again", clientAnchor},
	"client.ErrWriteBufferFull":     {"use socketio.ErrWriteBufferFull, which the caller of the emit gets", clientAnchor},
	"client.Namespace":              {"use *client.Client, *client.Socket or, for the emits, socketio.Endpoint", clientAnchor},
	"client.Namespace.*":            {"use *client.Client, *client.Socket or, for the emits, socketio.Endpoint", clientAnchor},
	"client.Socket.Emit":            {emitHint, clientAnchor},
	"client.Socket.Off":             {listenerHint, droppedAnchor},
	"client.Socket.On":              {listenerHint, droppedAnchor},
	"client.Socket.OnConnect":       {callbackHint, clientAnchor},
	"client.Socket.OnDisconnect":    {callbackHint, clientAnchor},
	"client.Socket.OnError":         {callbackHint, clientAnchor},
	"client.Socket.OnEvent":         {handlerHint, clientAnchor},
	"client.Socket.Once":            {listenerHint, droppedAnchor},
	"client.Socket.RegisterEvent":   {descriptorsHint, eventsAnchor},
	"client.Socket.RequestAck":      {descriptorsHint, eventsAnchor},
	"client.Socket.Send":            {emitHint, clientAnchor},
	"client.Socket.SendEvent":       {descriptorsHint, eventsAnchor},
	"client.WithPerMessageDeflate":  {"v2 does not compress", droppedAnchor},
}

const (
	emitHint     = "write the descriptor yourself for a parser.Buffer, a reserved name, an answer of more than two values, or one to a broadcast"
	handlerHint  = "write the descriptor yourself for more than two values, a parser.Buffer, an AckFunc, an interface{} that the handler looks into, or a reserved name"
	callbackHint = "write the function of v2 as a literal in a statement of its own"
	listenerHint = "v2 has one handler for each event: call the functions in it"
	reasonHint   = "use socketio.DisconnectReason or engineio.CloseReason"
	dataHint     = "the client of v2 has no data of the application: keep it in a variable"
	addressHint  = "the client of v2 does not show its transport"
)

// hintFor returns the hint for a declaration or one that names the table to look at.
func hintFor(name string) hint {
	if h, ok := hints[name]; ok {
		return h
	}
	if h, ok := hints[name[:strings.LastIndex(name, ".")]+".*"]; ok {
		return h
	}
	if _, ok := options[name]; ok {
		return hint{"build the options as one literal, whose fields they are", optionsAnchor}
	}
	if strings.HasPrefix(name, "client.") {
		return hint{"", clientAnchor}
	}
	return hint{"", mappingAnchor}
}
