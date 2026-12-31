package imports // want `the file needs another import`

import "example.com/app/imports/users"

// A file without an import of v1 uses a value of a v1 type.
func enter(name string) {
	users.Find(name).Join(name) // want `A, .*#rooms`
}
