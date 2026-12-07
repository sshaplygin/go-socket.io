module github.com/sshaplygin/go-socket.io/_examples/dockerize-default-http

go 1.22

require github.com/sshaplygin/go-socket.io v0.0.0-00010101000000-000000000000

require (
	github.com/gorilla/websocket v1.5.4-0.20240701034025-d67f41855da4 // indirect
	golang.org/x/net v0.26.0 // indirect
)

replace github.com/sshaplygin/go-socket.io => ../../
