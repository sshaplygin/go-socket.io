package admin

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Mode selects how much an admin client gets.
type Mode int

const (
	// ModeProduction sends statistics only.
	ModeProduction Mode = iota
	// ModeDevelopment adds the sockets, rooms and events of every client. Instrument refuses
	// it: stage B4 of docs/ROADMAP.md implements it.
	ModeDevelopment
)

// Options configures the instrumentation. Zero selects the default of a field; a negative
// number is an error.
type Options struct {
	Namespace string // "/admin"; a name without a leading slash gets one
	ServerID  string // the host name; must differ between servers and survive a restart

	Authenticate AuthFunc // required unless DisableAuth is true
	DisableAuth  bool
	Sessions     SessionStore  // NewMemorySessionStore()
	SessionTTL   time.Duration // 24 h

	Mode           Mode          // ModeProduction
	AllowCommands  bool          // false: read-only; Instrument refuses true until stage B4
	CommandTimeout time.Duration // 5 s

	MaxDevelopmentClients int // 8
	MaxSockets            int // 1000 in the view of a development client, its own included
	QueueRecords          int // 8192 for each development client
	QueueBytes            int // 8 MiB for each development client
	MaxPayloadBytes       int // 64 KiB
}

// normalize returns a copy of o with the defaults applied, except that of ServerID.
func (o Options) normalize() (Options, error) {
	if o.Namespace == "" {
		o.Namespace = "admin"
	}
	if !strings.HasPrefix(o.Namespace, "/") { // as Server.Namespace
		o.Namespace = "/" + o.Namespace
	}
	switch {
	case o.Namespace == "/":
		return Options{}, errors.New(`admin: Namespace must not be "/"`)
	case o.Authenticate == nil && !o.DisableAuth:
		return Options{}, errors.New("admin: Authenticate is required unless DisableAuth is set")
	case o.Authenticate != nil && o.DisableAuth:
		return Options{}, errors.New("admin: Authenticate and DisableAuth exclude each other")
	case o.Mode == ModeDevelopment:
		return Options{}, errors.New("admin: Mode: ModeDevelopment is not implemented yet")
	case o.Mode != ModeProduction:
		return Options{}, fmt.Errorf("admin: unknown Mode %d", o.Mode)
	case o.AllowCommands:
		return Options{}, errors.New("admin: AllowCommands is not implemented yet")
	}
	for _, d := range []struct {
		name     string
		value    *time.Duration
		fallback time.Duration
	}{
		{"SessionTTL", &o.SessionTTL, 24 * time.Hour},
		{"CommandTimeout", &o.CommandTimeout, 5 * time.Second},
	} {
		if err := bound(d.name, d.value, d.fallback); err != nil {
			return Options{}, err
		}
	}
	for _, n := range []struct {
		name     string
		value    *int
		fallback int
	}{
		{"MaxDevelopmentClients", &o.MaxDevelopmentClients, 8},
		{"MaxSockets", &o.MaxSockets, 1000},
		{"QueueRecords", &o.QueueRecords, 8192},
		{"QueueBytes", &o.QueueBytes, 8 << 20},
		{"MaxPayloadBytes", &o.MaxPayloadBytes, 64 << 10},
	} {
		if err := bound(n.name, n.value, n.fallback); err != nil {
			return Options{}, err
		}
	}
	if o.Sessions == nil {
		o.Sessions = NewMemorySessionStore()
	}
	return o, nil
}

// bound replaces a zero value by fallback and refuses a negative one.
func bound[T int | time.Duration](name string, value *T, fallback T) error {
	if *value < 0 {
		return fmt.Errorf("admin: %s must not be negative", name)
	}
	if *value == 0 {
		*value = fallback
	}
	return nil
}
