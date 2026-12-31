module github.com/sshaplygin/go-socket.io/v2/_examples/gradual-migration

go 1.26.0

require (
	github.com/sshaplygin/go-socket.io v1.5.0
	github.com/sshaplygin/go-socket.io/v2 v2.0.0-00010101000000-000000000000
)

require (
	github.com/gobwas/httphead v0.1.0 // indirect
	github.com/gobwas/ws v1.5.0 // indirect
	github.com/gorilla/websocket v1.5.4-0.20240701034025-d67f41855da4 // indirect
	golang.org/x/net v0.26.0 // indirect
)

replace (
	github.com/sshaplygin/go-socket.io => ../../../
	github.com/sshaplygin/go-socket.io/v2 => ../../
)
