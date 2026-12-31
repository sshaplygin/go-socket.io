package admin

import (
	"context"
	"sync"
	"time"
)

// SessionStore keeps login sessions. Implementations are safe for concurrent use and honour
// ctx. A session is unknown once ttl has passed since SaveSession. A session ID is a
// credential: whoever has it is logged in.
//
// The errors are logged, so their text must not have the session ID, as the error of a database can
// that quotes its key. A method must not end its goroutine with runtime.Goexit: the client then gets
// another answer than "invalid credentials", and the UI opens no login dialog for it when it connects
// again.
type SessionStore interface {
	SaveSession(ctx context.Context, id string, ttl time.Duration) error
	SessionExists(ctx context.Context, id string) (bool, error)
}

// maxSessions bounds a MemorySessionStore.
const maxSessions = 10_000

// MemorySessionStore is a SessionStore of this process. It keeps at most 10 000 sessions
// and drops those that expire first.
type MemorySessionStore struct {
	mu      sync.Mutex
	expires map[string]time.Time // by session ID
}

var _ SessionStore = (*MemorySessionStore)(nil)

// NewMemorySessionStore returns an empty store.
func NewMemorySessionStore() *MemorySessionStore {
	return new(MemorySessionStore)
}

// SaveSession implements SessionStore. Saving a known session again sets its time anew.
func (s *MemorySessionStore) SaveSession(ctx context.Context, id string, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, known := s.expires[id]; !known && len(s.expires) >= maxSessions {
		s.evict(now)
	}
	if s.expires == nil {
		s.expires = make(map[string]time.Time)
	}
	s.expires[id] = now.Add(ttl)
	return nil
}

// evict drops the sessions that have expired or, when there is none, the one that expires
// first. mu is held.
func (s *MemorySessionStore) evict(now time.Time) {
	var first string
	for id, at := range s.expires {
		if !now.Before(at) {
			delete(s.expires, id)
		} else if first == "" || at.Before(s.expires[first]) {
			first = id
		}
	}
	if len(s.expires) >= maxSessions {
		delete(s.expires, first)
	}
}

// SessionExists implements SessionStore.
func (s *MemorySessionStore) SessionExists(ctx context.Context, id string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	at, known := s.expires[id]
	if known && !time.Now().Before(at) {
		delete(s.expires, id)
		known = false
	}
	return known, nil
}

// Clear forgets every session. It ends no connection.
func (s *MemorySessionStore) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.expires)
}
