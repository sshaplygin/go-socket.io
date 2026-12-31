package polling

import (
	"errors"
	"mime"
	"strings"
)

type Addr struct {
	Host string
}

func (a Addr) Network() string {
	return "tcp"
}

func (a Addr) String() string {
	return a.Host
}

// contentType is the type of every polling body that this package sends.
const contentType = "text/plain; charset=UTF-8"

var errInvalidContentType = errors.New("invalid content-type")

// checkPostType refuses the POST of the content type m that the Node server refuses:
// application/octet-stream, which Engine.IO v3 used for binary payloads. Any other type, and none, is
// accepted: clients send text/plain without a charset, for example.
func checkPostType(m string) error {
	typ, _, _ := strings.Cut(m, ";")
	if strings.EqualFold(strings.TrimSpace(typ), "application/octet-stream") {
		return errInvalidContentType
	}
	return nil
}

// checkContentType accepts text/plain in UTF-8, the type of every response of a v4 server.
func checkContentType(m string) error {
	typ, params, err := mime.ParseMediaType(m)
	if err != nil {
		return err
	}
	if typ != "text/plain" {
		return errInvalidContentType
	}
	if strings.ToLower(params["charset"]) != "utf-8" {
		return errors.New("invalid charset")
	}
	return nil
}
