module github.com/sshaplygin/go-socket.io/v2/_examples/admin

go 1.26.0

require (
	github.com/sshaplygin/go-socket.io/v2 v2.0.0-00010101000000-000000000000
	github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2 v2.0.0-00010101000000-000000000000
	golang.org/x/crypto v0.62.0
)

require (
	github.com/gobwas/httphead v0.1.0 // indirect
	github.com/gobwas/ws v1.6.1 // indirect
)

replace (
	github.com/sshaplygin/go-socket.io/v2 => ../../
	github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2 => ../../contrib/admin
)
