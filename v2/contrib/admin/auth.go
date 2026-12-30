package admin

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"time"

	"golang.org/x/crypto/bcrypt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// AuthFunc reports whether the credentials are valid; neither is empty. It must take the same
// time for an unknown username as for a wrong password. ctx ends before
// socketio.Options.ConnectTimeout, and a result that comes after its end is a failure. An
// AuthFunc must return when ctx ends: until it returns it holds one of the CONNECT slots
// of its session (socketio.Options.MaxConcurrentConnects).
//
// An error is a failed login too. It is logged, so its text must not have the password.
// An AuthFunc must not end its goroutine with runtime.Goexit: the client then gets another
// answer than "invalid credentials", and the UI opens no login dialog for it when it connects again.
type AuthFunc func(ctx context.Context, username, password string) (bool, error)

// errInvalidCredentials is the answer to every failure but errTooManyClients. The UI opens its login dialog on a
// reconnection for this text only.
var errInvalidCredentials = errors.New("invalid credentials")

// errTooManyClients is the answer to a client that has passed the check when
// Options.MaxDevelopmentClients are connected.
var errTooManyClients = errors.New("too many admin clients")

// The values of by in the record of a login.
const (
	byCredentials = "credentials"
	bySession     = "session"
	byNone        = "none"
)

// failure tells why a login failed. The reasons are those of docs/ADMIN_UI.md, Log records.
type failure struct {
	reason string
	err    error // for the record, or nil
}

const (
	reasonCredentials = "credentials"
	reasonSession     = "session"
	reasonPayload     = "payload"
	reasonTimeout     = "timeout"
	reasonError       = "error"
	reasonTooMany     = "too many clients"
	reasonNotStarted  = "not started" // or closed
)

// failed returns the failure for an error of a check or of its context.
func failed(err error) *failure {
	if errors.Is(err, context.DeadlineExceeded) {
		return &failure{reasonTimeout, err}
	}
	return &failure{reasonError, err}
}

// authenticate is the middleware of the admin namespace. It marks the socket whose check
// succeeds.
func (a *Admin) authenticate(ctx context.Context, log *slog.Logger, s *socketio.Socket, payload json.RawMessage) error {
	c, f := a.login(ctx, payload)
	if f == nil && ctx.Err() != nil { // the client is gone or was answered
		f = failed(ctx.Err())
	}
	if f == nil {
		f = a.mark(s, c)
	}
	args := []any{"sid", ctx.Value(sidKey{}), "remote_addr", fmt.Sprint(s.RemoteAddr())}
	if f == nil {
		log.InfoContext(ctx, "admin: login", append(args, "by", c.by)...)
		return nil
	}
	args = append(args, "reason", f.reason)
	if f.err != nil {
		args = append(args, "err", f.err)
	}
	log.WarnContext(ctx, "admin: login failed", args...)
	if f.reason == reasonTooMany {
		return errTooManyClients
	}
	return errInvalidCredentials
}

// namespace returns the admin namespace. It is nil until Start has succeeded, thus not for a client
// that was admitted.
func (a *Admin) namespace() *socketio.Namespace {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.nsp
}

// login checks the payload of a CONNECT.
func (a *Admin) login(ctx context.Context, payload json.RawMessage) (*client, *failure) {
	if !a.admitting() {
		return nil, &failure{reason: reasonNotStarted}
	}
	if a.cfg.DisableAuth {
		return &client{by: byNone}, nil
	}
	var p struct {
		Username  string `json:"username"`
		Password  string `json:"password"`
		SessionID string `json:"sessionId"`
	}
	if len(payload) > 0 && json.Unmarshal(payload, &p) != nil {
		return nil, &failure{reason: reasonPayload} // the error can quote the payload
	}
	ctx, cancel := checkContext(ctx)
	defer cancel()
	reason := reasonCredentials
	if p.SessionID != "" {
		if a.knows(ctx, p.SessionID) {
			return &client{by: bySession}, nil
		}
		reason = reasonSession
	}
	if err := ctx.Err(); err != nil {
		return nil, failed(err)
	}
	if p.Username == "" || p.Password == "" {
		return nil, &failure{reason: reason}
	}
	valid, err := a.cfg.Authenticate(ctx, p.Username, p.Password)
	switch {
	case ctx.Err() != nil:
		return nil, failed(ctx.Err())
	case err != nil:
		return nil, failed(err)
	case !valid:
		return nil, &failure{reason: reasonCredentials}
	}
	return &client{by: byCredentials, session: a.newSession(ctx)}, nil
}

// checkContext returns the context of the store and of Authenticate. It ends one second before
// the time that ctx has left for the CONNECT, or after half of it when that is below two
// seconds, so that a check that waits for its context is still answered.
func checkContext(ctx context.Context) (context.Context, context.CancelFunc) {
	end, ok := ctx.Deadline()
	if !ok {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, end.Add(-min(time.Second, time.Until(end)/2)))
}

// maxSessionID bounds the session IDs that the store is asked for, in bytes.
const maxSessionID = 128

// knows reports whether the store has the session id. An error counts as an unknown session, and
// so does an answer that comes after the end of ctx.
func (a *Admin) knows(ctx context.Context, id string) bool {
	if len(id) > maxSessionID {
		return false
	}
	known, err := a.cfg.Sessions.SessionExists(ctx, id)
	if err != nil {
		a.storeFailed(ctx, err)
		return false
	}
	return known && ctx.Err() == nil
}

// newSession saves a new session and returns its ID, or "" when that fails.
func (a *Admin) newSession(ctx context.Context) string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // never fails
	id := hex.EncodeToString(b[:])
	err := a.cfg.Sessions.SaveSession(ctx, id, a.cfg.SessionTTL)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		a.storeFailed(ctx, err)
		return ""
	}
	return id
}

func (a *Admin) storeFailed(ctx context.Context, err error) {
	a.namespace().Logger().WarnContext(ctx, "admin: session store failed", "sid", ctx.Value(sidKey{}), "err", err)
}

const (
	// maxChecks bounds the bcrypt checks of one BasicAuth that run at once.
	maxChecks = 4

	// checkTime is what a check needs of its context to start bcrypt. A context that had less
	// than twice as much at the call needs half of what it had.
	checkTime = 2 * time.Second
)

var (
	bcryptHash = regexp.MustCompile(`^\$2[aby]\$[0-9]{2}\$[./A-Za-z0-9]{53}$`)
	errLate    = fmt.Errorf("admin: no time left to check the password: %w", context.DeadlineExceeded)
)

// BasicAuth accepts one username with a bcrypt hash of its password. At most four checks of
// the returned AuthFunc run at once; the others wait and return when ctx ends. A check does
// not start bcrypt, which cannot be interrupted, when less than two seconds of ctx are
// left, or instead less than half of what ctx had at the call when that was below four seconds.
//
// It returns an error for an empty username and for a hash that is malformed or has another
// prefix than $2a$, $2b$ and $2y$. bcrypt reads the first 72 bytes of a password.
func BasicAuth(username string, hash []byte) (AuthFunc, error) {
	if username == "" {
		return nil, errors.New("admin: empty username")
	}
	if !bcryptHash.Match(hash) {
		return nil, errors.New("admin: malformed bcrypt hash")
	}
	if _, err := bcrypt.Cost(hash); err != nil {
		return nil, fmt.Errorf("admin: malformed bcrypt hash: %w", err)
	}
	hash = slices.Clone(hash)
	b := &basicAuth{
		username: sha256.Sum256([]byte(username)),
		turns:    make(chan struct{}, maxChecks),
		compare:  func(password []byte) error { return bcrypt.CompareHashAndPassword(hash, password) },
	}
	return b.check, nil
}

type basicAuth struct {
	username [sha256.Size]byte
	turns    chan struct{}
	compare  func(password []byte) error // bcrypt
}

func (b *basicAuth) check(ctx context.Context, username, password string) (bool, error) {
	end, limited := ctx.Deadline()
	needed := min(checkTime, time.Until(end)/2)
	select {
	case b.turns <- struct{}{}:
		defer func() { <-b.turns }()
	case <-ctx.Done():
		return false, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if limited && time.Until(end) < needed {
		return false, errLate
	}
	got := sha256.Sum256([]byte(username))
	// The password is checked for every username, so that the time tells nothing about it.
	err := b.compare([]byte(password))
	known := subtle.ConstantTimeCompare(got[:], b.username[:]) == 1
	switch {
	case errors.Is(err, bcrypt.ErrMismatchedHashAndPassword):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("admin: %w", err)
	}
	return known, nil
}
