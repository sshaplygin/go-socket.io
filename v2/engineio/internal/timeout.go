package internal

import "time"

// DefaultWriteTimeout bounds one network write of a transport whose WriteTimeout is
// zero.
const DefaultWriteTimeout = 10 * time.Second

// WriteTimeout resolves the WriteTimeout field of a transport: zero means
// DefaultWriteTimeout, and a negative value means no bound, returned as zero.
func WriteTimeout(d time.Duration) time.Duration {
	if d == 0 {
		return DefaultWriteTimeout
	}
	return max(d, 0)
}
