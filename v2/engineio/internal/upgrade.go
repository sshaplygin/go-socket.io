package internal

import (
	"io"
	"net/http"
	"time"
)

// DefaultUpgradeTimeout is the upgrade window when none is configured: the
// upgradeTimeout of the Node server.
const DefaultUpgradeTimeout = 10 * time.Second

// ReserveUpgrade takes the upgrade reservation of session, a *session.Session, before
// the connection of the upgrade is accepted. It reports false when the session is
// closed, or when an upgrade holds the reservation or has already switched the
// session. The reserved upgrade must receive the probe and UPGRADE within timeout of
// the accept. Package session sets it; engineio.Server calls it.
var ReserveUpgrade func(session io.Closer, timeout time.Duration) bool

// StartUpgrade calls the UpgradeStart hook of a reserved upgrade to transport to, after the
// hooks of the opening of the session and of an upgrade before it have returned. It reports
// false, without a call, when the session is closed by then. After true, either
// Session.Upgrade or EndUpgrade must follow. Package session sets it; engineio.Server calls it.
var StartUpgrade func(session io.Closer, to string) bool

// EndUpgrade calls the UpgradeEnd hook of a started upgrade whose connection was not accepted.
// Package session sets it; engineio.Server calls it.
var EndUpgrade func(session io.Closer, err error)

// Closed reports whether session, a *session.Session, has been closed. Package session
// sets it; engineio.Server calls it.
var Closed func(session io.Closer) bool

// ReleaseUpgrade returns the reservation of an upgrade whose connection was not
// accepted. Package session sets it; engineio.Server calls it.
var ReleaseUpgrade func(session io.Closer)

// Serving returns the connection of session, or nil when that serves no requests, and the name of
// its transport, both of one moment: an upgrade can replace them at any time. Only a request that
// names this transport is for this connection. Package session sets it; engineio.Server calls it.
var Serving func(session io.Closer) (conn http.Handler, transport string)

// BoundPost calls BoundBody for r, a POST of session, with the read deadline of the session. Package
// session sets it; engineio.Server calls it for a connection that does not bound its requests.
var BoundPost func(session io.Closer, w http.ResponseWriter, r *http.Request)
