package imports

import . "github.com/sshaplygin/go-socket.io" // want `the import path becomes`

import "time"

const maximum = time.Minute

func root(s *Server) *ServerNamespace { // want `ServerNamespace becomes`
	return s.Of("/") // want `Of becomes Server.Namespace.*B, .*#namespaces`
}

func same(a, b Conn) bool { return a == b } // want `Conn becomes`
