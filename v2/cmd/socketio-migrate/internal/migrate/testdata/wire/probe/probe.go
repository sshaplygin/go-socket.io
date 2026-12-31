// Package probe does not use v1 and has the protocol of v1 all the same.
package probe

const (
	url   = `http://127.0.0.1:8000/socket.io/?transport=polling&EIO=3` // want `HTTP 400: .* \[C\W .*#wire-upgrade`
	later = "/socket.io/?EIO=30"
	next  = "/socket.io/?EIO=4"
)
