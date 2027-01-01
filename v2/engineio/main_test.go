package engineio_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestMain panics when a goroutine is still in the engine 5 s after the tests. It covers what
// the gate of newGuardFixture does not see: tests without the fixture, and a goroutine of a
// test that enters the engine after the fixture of that test has ended. Otherwise the status
// of the tests is that of the binary.
func TestMain(m *testing.M) {
	m.Run()
	left := engineGoroutines(nil)
	for start := time.Now(); len(left) > 0 && time.Since(start) < 5*time.Second; left = engineGoroutines(nil) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(left) > 0 {
		panic(fmt.Sprintf("%d goroutines are left in the engine after the tests:\n%s",
			len(left), strings.Join(slices.Collect(maps.Values(left)), "\n\n")))
	}
}
