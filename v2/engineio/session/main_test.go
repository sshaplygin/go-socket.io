package session

import (
	"fmt"
	"testing"
	"time"
)

// TestMain panics when goroutines of the package are left after the tests.
func TestMain(m *testing.M) {
	m.Run()
	n, stacks := libraryGoroutines()
	for start := time.Now(); n > 0 && time.Since(start) < 5*time.Second; n, stacks = libraryGoroutines() {
		time.Sleep(10 * time.Millisecond)
	}
	if n > 0 {
		panic(fmt.Sprintf("%d goroutines are left after the tests:\n%s", n, stacks))
	}
}
