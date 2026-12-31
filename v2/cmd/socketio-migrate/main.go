// Command socketio-migrate rewrites a project that uses the v1 module
// github.com/sshaplygin/go-socket.io into code for the v2 module
// github.com/sshaplygin/go-socket.io/v2.
//
// The project has to build with v1 when the tool runs. Commit it first, then show the edits,
// apply them and change the requirement:
//
//	go run github.com/sshaplygin/go-socket.io/v2/cmd/socketio-migrate@<version> -fix -diff ./...
//	go run github.com/sshaplygin/go-socket.io/v2/cmd/socketio-migrate@<version> -fix ./...
//	go get github.com/sshaplygin/go-socket.io/v2
//	go mod tidy
//
// The go command that runs the tool has to be at least as new as the go directive of the project
// and must not switch down: `go run <package>@<version>` selects the toolchain of the tool, not
// that of the project. For a project that declares a later version than the local go command,
// name it, for example GOTOOLCHAIN=go1.26.0 go run ...
//
// Without -fix the tool prints its diagnostics only, and -diff has no effect. All analyzers
// have to run together: they share the names and the statements that they add. A file that the
// current GOOS, GOARCH or build tags leave out is not rewritten and has no diagnostic.
//
// Every diagnostic has a category and a link to the migration guide:
//
//   - A: a mechanical edit.
//   - B: an edit to review, or a behaviour that changes with it.
//   - C: a use of v1 that the tool does not rewrite. The build with v2 fails there, apart from the
//     two notices below. Where v2 has a declaration of the same name, the tool replaces the name
//     by an undefined identifier that starts with TODO_socketio_migrate_, so that code of another
//     meaning does not build.
//
// The tool rewrites a server and a Go client: the imports, the options, Conn and the IDs of the
// sockets, the callbacks and the middleware, untyped events and emits with their acknowledgements,
// rooms, namespaces, Serve, Connect and Close. Where a Conn of the server becomes a value of an
// interface of the project, it writes an adapter. The typed events of v1, the Redis adapter and
// what v2 does not have are category C. Two diagnostics of category C name what no build shows:
// the upgrade of the JavaScript clients, once for each package that uses v1, and a string with
// EIO=3, the protocol version that v2 does not serve.
//
// The exit status is 0 without a diagnostic, 3 with one, also after -fix, and 1 after an error.
// The go run command turns every status other than 0 into 1 and prints the original one.
package main

import (
	"golang.org/x/tools/go/analysis/multichecker"

	"github.com/sshaplygin/go-socket.io/v2/cmd/socketio-migrate/internal/migrate"
)

func main() { multichecker.Main(migrate.Analyzers()...) }
