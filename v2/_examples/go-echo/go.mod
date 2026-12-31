module github.com/sshaplygin/go-socket.io/v2/_examples/go-echo

go 1.26.0

require (
	github.com/labstack/echo/v5 v5.5.0
	github.com/sshaplygin/go-socket.io/v2 v2.0.0-00010101000000-000000000000
)

require (
	github.com/gobwas/httphead v0.1.0 // indirect
	github.com/gobwas/ws v1.5.0 // indirect
)

replace github.com/sshaplygin/go-socket.io/v2 => ../../
