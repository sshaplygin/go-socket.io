// Package wallstep gives the tests of engineio an instant that was read before a step of the system
// clock, which a test cannot move. It imports no package of this repository, so in-package
// tests can use it.
package wallstep

import (
	"testing"
	"time"
	"unsafe"
)

// Before returns t as it would be if time.Now had been read before the system clock moved by step: the
// monotonic reading is that of t, and the wall clock reading is step behind it. It fails the test when t
// has no monotonic reading.
func Before(tb testing.TB, t time.Time, step time.Duration) time.Time {
	tb.Helper()
	type readings struct { // how time.Time begins
		wall uint64
		ext  int64 // the monotonic reading, when there is one
	}
	moved := t.Add(-step)
	(*readings)(unsafe.Pointer(&moved)).ext = (*readings)(unsafe.Pointer(&t)).ext
	if moved.Sub(t) != 0 || moved.Round(0).Sub(t.Round(0)) != -step {
		tb.Fatalf("no instant before a step of %v: %v from %v", step, moved, t)
	}
	return moved
}
